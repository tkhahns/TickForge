// Order reference -> order, as an open-addressing table with linear probing.
//
// 16-byte entries sit four to a cache line, so a lookup that lands in the home
// line usually resolves without a second miss. Sized at about four times the
// peak live-order count (around 25% load), probe runs stay short.
//
// Deletion shifts later entries backward instead of leaving tombstones.
// Tombstones lengthen every probe as the session goes on; with backward shift
// the table at 16:00 probes exactly as it did at 09:31.
#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>
#include "mem.hpp"

namespace tf {

struct Order {
  uint64_t ref;      // 0 marks an empty slot
  uint32_t px_side;  // price, with the side in the top bit (1 = ask)
  uint32_t qty;      // open quantity
};
static_assert(sizeof(Order) == 16);

template <class E = Order>
class FlatMap {
 public:
  explicit FlatMap(unsigned log2_slots)
      : shift_(64 - log2_slots),
        mask_((size_t(1) << log2_slots) - 1),
        limit_(((size_t(1) << log2_slots) / 8) * 7),
        tab_(static_cast<E*>(huge_alloc(sizeof(E) << log2_slots))) {}
  FlatMap(const FlatMap&) = delete;
  FlatMap& operator=(const FlatMap&) = delete;

  // Fibonacci hashing: the multiply spreads sequential references across the
  // whole table and the top bits select the slot.
  size_t home(uint64_t ref) const noexcept { return size_t((ref * 0x9E3779B97F4A7C15ull) >> shift_); }
  void prefetch(uint64_t ref) const noexcept { __builtin_prefetch(&tab_[home(ref)], 1, 1); }

  size_t size() const noexcept { return size_; }
  size_t capacity() const noexcept { return mask_ + 1; }
  bool full() const noexcept { return size_ >= limit_; }  // refuse inserts past 87.5% load

  // `ref` must be non-zero.
  E* find(uint64_t ref) noexcept {
    for (size_t i = home(ref);; i = (i + 1) & mask_) {
      E& e = tab_[i];
      if (e.ref == ref) return &e;
      if (e.ref == 0) return nullptr;
    }
  }

  // Claims a slot for `ref` and returns it with only `ref` set, or nullptr if
  // the reference is already present. Check full() first.
  E* insert(uint64_t ref) noexcept {
    for (size_t i = home(ref);; i = (i + 1) & mask_) {
      E& e = tab_[i];
      if (e.ref == 0) {
        e.ref = ref;
        ++size_;
        return &e;
      }
      if (e.ref == ref) return nullptr;
    }
  }

  // Backward-shift delete. Walk the run after the hole; any entry whose home
  // slot is not strictly inside (hole, entry] could no longer be found if the
  // hole stayed empty, so move it back into the hole and carry on from where
  // it was. `stays` handles the run wrapping past the end of the table.
  void erase(E* e) noexcept {
    size_t i = size_t(e - tab_), j = i;
    for (;;) {
      j = (j + 1) & mask_;
      if (tab_[j].ref == 0) break;
      const size_t k = home(tab_[j].ref);
      const bool stays = (i <= j) ? (i < k && k <= j) : (i < k || k <= j);
      if (stays) continue;
      tab_[i] = tab_[j];
      i = j;
    }
    tab_[i].ref = 0;
    --size_;
  }

  void clear() noexcept {
    std::memset(static_cast<void*>(tab_), 0, sizeof(E) * (mask_ + 1));
    size_ = 0;
  }

  template <class F>
  void for_each(F&& f) const {
    for (size_t i = 0; i <= mask_; ++i)
      if (tab_[i].ref) f(tab_[i]);
  }

 private:
  const unsigned shift_;
  const size_t mask_;
  const size_t limit_;
  E* const tab_;
  size_t size_ = 0;
};

using OrderMap = FlatMap<Order>;

}  // namespace tf
