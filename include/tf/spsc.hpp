// Lock-free single-producer / single-consumer rings.
//
//   PacketRing    reader thread -> processor thread. The slots ARE the receive
//                 buffers: recvmmsg's iovecs point at the next free slots, so
//                 the kernel's copy lands each datagram where the decoder will
//                 read it and nothing copies the payload again.
//   SpscQueue<T>  processor thread -> tick-store writer, small values by copy.
//
// Why no lock is needed: each cursor has exactly one writer. The producer
// fills slots and then does one release-store of `tail`; that store publishes
// everything written before it, and the consumer's acquire-load of `tail` is
// the point from which it may read those slots. `head` works the same way in
// the other direction.
//
// Why each side caches the other's cursor: the producer only needs `head` to
// know it is not overwriting unread slots, and a stale (smaller) value is
// always safe. So it keeps the last value it loaded and re-reads the shared
// atomic only when that copy says the ring is full. The consumer does the same
// with `tail` and "empty". Without this both cursor cache lines would bounce
// between the two cores on every packet.
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include "mem.hpp"

namespace tf {

constexpr size_t kSlotBytes = 2048;

struct alignas(64) Slot {
  uint64_t rx_tsc;      // TSC when recvmmsg handed this packet to user space
  uint64_t rx_wall_ns;  // kernel receive stamp (SO_TIMESTAMPNS), 0 if not enabled
  uint32_t len;
  uint32_t src;         // 0 = the live line, 1 = a unicast retransmission
  uint8_t data[kSlotBytes - 24];
};
static_assert(sizeof(Slot) == kSlotBytes, "slot must stay a power of two");

class PacketRing {
 public:
  explicit PacketRing(unsigned log2_slots)
      : mask_((uint64_t(1) << log2_slots) - 1), slots_(static_cast<Slot*>(huge_alloc(sizeof(Slot) << log2_slots))) {}
  PacketRing(const PacketRing&) = delete;
  PacketRing& operator=(const PacketRing&) = delete;

  uint64_t capacity() const noexcept { return mask_ + 1; }
  Slot& slot(uint64_t i) noexcept { return slots_[i & mask_]; }

  // producer side
  uint64_t head_acquire() const noexcept { return head_.load(std::memory_order_acquire); }
  void publish(uint64_t new_tail) noexcept { tail_.store(new_tail, std::memory_order_release); }
  // consumer side
  uint64_t tail_acquire() const noexcept { return tail_.load(std::memory_order_acquire); }
  void consume(uint64_t new_head) noexcept { head_.store(new_head, std::memory_order_release); }

 private:
  const uint64_t mask_;
  Slot* const slots_;
  alignas(64) std::atomic<uint64_t> tail_{0};  // written only by the producer
  alignas(64) std::atomic<uint64_t> head_{0};  // written only by the consumer
  char pad_[64 - sizeof(std::atomic<uint64_t>)];
};

// Producer's view of a PacketRing: its own cursor plus the cached copy of head.
class RingWriter {
 public:
  explicit RingWriter(PacketRing& r) : r_(r), cap_(r.capacity()) {}

  // Free slots available, at most `want`. Touches the consumer's cursor only
  // when the cached copy cannot satisfy the request.
  unsigned reserve(unsigned want) noexcept {
    uint64_t free_slots = cap_ - (tail_ - head_cache_);
    if (free_slots < want) {
      head_cache_ = r_.head_acquire();
      free_slots = cap_ - (tail_ - head_cache_);
    }
    return free_slots < want ? unsigned(free_slots) : want;
  }
  Slot& slot(unsigned i) noexcept { return r_.slot(tail_ + i); }
  // One release-store for the whole batch.
  void commit(unsigned n) noexcept {
    tail_ += n;
    r_.publish(tail_);
  }
  uint64_t tail() const noexcept { return tail_; }

 private:
  PacketRing& r_;
  const uint64_t cap_;
  uint64_t tail_ = 0, head_cache_ = 0;
};

// Consumer's view: its own cursor plus the cached copy of tail.
class RingReader {
 public:
  explicit RingReader(PacketRing& r) : r_(r) {}

  // Packets ready to read, at most `want`. Re-reads the producer's cursor only
  // when the cached copy says the ring is empty.
  unsigned available(unsigned want) noexcept {
    if (tail_cache_ == head_) tail_cache_ = r_.tail_acquire();
    const uint64_t n = tail_cache_ - head_;
    return n < want ? unsigned(n) : want;
  }
  Slot& slot(unsigned i) noexcept { return r_.slot(head_ + i); }
  void release(unsigned n) noexcept {
    head_ += n;
    r_.consume(head_);
  }
  uint64_t head() const noexcept { return head_; }
  // Exact emptiness check for shutdown, bypassing the cache.
  bool drained() noexcept { return r_.tail_acquire() == head_; }

 private:
  PacketRing& r_;
  uint64_t head_ = 0, tail_cache_ = 0;
};

// Bounded SPSC queue of trivially copyable values. push() never blocks: when
// the consumer is behind it returns false and the caller counts the drop, so a
// slow consumer can never back up into the producer.
template <class T>
class SpscQueue {
 public:
  explicit SpscQueue(unsigned log2_cap)
      : mask_((uint64_t(1) << log2_cap) - 1), buf_(static_cast<T*>(huge_alloc(sizeof(T) << log2_cap))) {}
  SpscQueue(const SpscQueue&) = delete;
  SpscQueue& operator=(const SpscQueue&) = delete;

  uint64_t capacity() const noexcept { return mask_ + 1; }

  // ---- producer ----
  bool push(const T& v) noexcept {
    if (p_.tail - p_.head_cache > mask_) {
      p_.head_cache = head_.load(std::memory_order_acquire);
      if (p_.tail - p_.head_cache > mask_) return false;
    }
    buf_[p_.tail++ & mask_] = v;
    return true;
  }
  // Publish everything pushed since the last flush: one release-store per batch.
  void flush() noexcept {
    if (p_.tail != p_.published) {
      p_.published = p_.tail;
      tail_.store(p_.tail, std::memory_order_release);
    }
  }

  // ---- consumer ----
  template <class F>
  size_t drain(F&& f, size_t max) noexcept {
    if (c_.tail_cache == c_.head) c_.tail_cache = tail_.load(std::memory_order_acquire);
    uint64_t n = c_.tail_cache - c_.head;
    if (n > max) n = max;
    for (uint64_t i = 0; i < n; ++i) f(buf_[(c_.head + i) & mask_]);
    if (n) {
      c_.head += n;
      head_.store(c_.head, std::memory_order_release);
    }
    return size_t(n);
  }

 private:
  const uint64_t mask_;
  T* const buf_;
  struct alignas(64) Producer { uint64_t tail = 0, published = 0, head_cache = 0; } p_;  // producer-private
  alignas(64) std::atomic<uint64_t> tail_{0};
  alignas(64) std::atomic<uint64_t> head_{0};
  struct alignas(64) Consumer { uint64_t head = 0, tail_cache = 0; } c_;                 // consumer-private
};

}  // namespace tf
