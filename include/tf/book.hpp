// L2 book building from an order-by-order feed.
//
// Two flat structures, both sized at start-up so the hot path never allocates
// and never page-faults:
//
//   order map     order reference -> price, side, open quantity (order_map.hpp)
//   price ladder  per symbol and side, 4,096 aggregate quantities indexed by
//                 tick offset from a base fixed by the first price seen
//
// Stock locate is a small integer per symbol, so it indexes the ladder array
// directly and no symbol is ever hashed. Messages are decoded in place: every
// field is read straight out of the receive buffer and nothing is copied.
#pragma once
#include <cstdint>
#include <cstring>
#include <vector>
#include "mem.hpp"
#include "order_map.hpp"
#include "spsc.hpp"
#include "wire.hpp"

namespace tf {

enum class TickMode : uint8_t {
  None = 0,
  Bbo = 1,  // trades ('T') and best-bid/offer changes ('Q') only
  All = 2,  // one row per order message, with price and side resolved from the book
};

struct Tick {
  uint64_t ts;      // exchange timestamp, ns since midnight
  uint32_t price;   // four implied decimals
  uint32_t qty;
  uint16_t locate;
  uint8_t type;     // All: A E X D U.  Bbo: T (trade), Q (new best on `side`)
  uint8_t side;     // 'B' or 'S'
};
static_assert(sizeof(Tick) == 24);
using TickQueue = SpscQueue<Tick>;

struct EngineStats {
  uint64_t add = 0, exec = 0, cancel = 0, del = 0, replace = 0;
  uint64_t ignored = 0;          // message types the book does not use
  uint64_t unknown_ref = 0;      // execute/cancel/delete/replace for a reference we never saw (routine after a gap)
  uint64_t out_of_window = 0;    // price outside the ladder window, or not on the tick grid
  uint64_t malformed = 0;        // bad framing, zero reference, bad side or price
  uint64_t dup_add = 0;          // add for a reference that is already live
  uint64_t map_full = 0;
  uint64_t overfill = 0;         // reduction larger than the order's open quantity
  uint64_t level_underflow = 0;  // reduction larger than the level's quantity
  uint64_t bad_locate = 0;
  uint64_t chk_ok = 0, chk_bad = 0;  // publisher book checksums that matched / did not
  uint64_t tick_drops = 0;       // ticks dropped because the store writer was behind
};

class L2Engine {
 public:
  static constexpr int32_t kLevels = 4096;
  static constexpr uint32_t kTick = 100;  // one cent in ITCH price units (four implied decimals)

  L2Engine(uint32_t symbols, unsigned orders_log2)
      : nsym_(symbols),
        map_(orders_log2),
        levels_(static_cast<uint32_t*>(huge_alloc(size_t(symbols) * 2 * kLevels * sizeof(uint32_t)))),
        books_(symbols) {
    reset_books();
  }
  L2Engine(const L2Engine&) = delete;
  L2Engine& operator=(const L2Engine&) = delete;

  void set_prefetch(bool on) noexcept { prefetch_ = on; }
  void set_ticks(TickQueue* q, TickMode mode) noexcept {
    ticks_ = q;
    mode_ = q ? mode : TickMode::None;
  }

  // Pass 1 of packet processing: start loading the order-map line this message
  // will need, so the miss overlaps with framing the rest of the packet.
  void prefetch(const uint8_t* m) const noexcept {
    if (!prefetch_) return;
    map_.prefetch(be64(m + itch::oRef));
    if (m[0] == 'U') map_.prefetch(be64(m + itch::oReplNewRef));
  }

  // Pass 2. The caller has already checked the message is at least
  // itch::min_len(type) bytes, so every read below is in bounds.
  void on_message(const uint8_t* m) noexcept {
    const uint32_t loc = be16(m + itch::oLocate);
    if (loc >= nsym_) [[unlikely]] { ++st_.bad_locate; return; }
    Book& b = books_[loc];
    const uint64_t ref = be64(m + itch::oRef);
    const uint8_t type = m[0];
    if (type == itch::kChecksum) [[unlikely]] {
      if (checksum_of(b) == ref) ++st_.chk_ok; else ++st_.chk_bad;
      return;
    }
    if (ref == 0) [[unlikely]] { ++st_.malformed; return; }
    switch (type) {
      case 'A': case 'F': {
        ++st_.add;
        const uint8_t s = m[itch::oAddSide];
        const uint32_t price = be32(m + itch::oAddPrice);
        if ((s != 'B' && s != 'S') || (price >> 31)) [[unlikely]] { ++st_.malformed; return; }
        const uint32_t side = (s == 'S');
        const uint32_t shares = be32(m + itch::oAddShares);
        const bool touched = add_order(b, ref, side, shares, price);
        if (mode_ != TickMode::None) {
          if (mode_ == TickMode::All) emit(m, loc, 'A', side, price, shares);
          else if (touched) emit_quote(m, b, loc, side);
        }
        break;
      }
      case 'E': case 'C':
      case 'X': {
        const bool is_exec = (type != 'X');
        if (is_exec) ++st_.exec; else ++st_.cancel;
        Order* o = map_.find(ref);
        if (!o) [[unlikely]] { ++st_.unknown_ref; return; }
        uint32_t shares = be32(m + itch::oShares);
        if (shares > o->qty) [[unlikely]] { ++st_.overfill; shares = o->qty; }
        const uint32_t price = o->px_side & kPriceMask, side = o->px_side >> 31;
        o->qty -= shares;
        if (o->qty == 0) map_.erase(o);
        const bool touched = level_sub(b, side, price, shares);
        if (mode_ != TickMode::None) {
          if (mode_ == TickMode::All) emit(m, loc, is_exec ? 'E' : 'X', side, price, shares);
          else {
            if (is_exec) emit(m, loc, 'T', side, price, shares);
            if (touched) emit_quote(m, b, loc, side);
          }
        }
        break;
      }
      case 'D': {
        ++st_.del;
        Order* o = map_.find(ref);
        if (!o) [[unlikely]] { ++st_.unknown_ref; return; }
        const uint32_t price = o->px_side & kPriceMask, side = o->px_side >> 31, shares = o->qty;
        map_.erase(o);
        const bool touched = level_sub(b, side, price, shares);
        if (mode_ != TickMode::None) {
          if (mode_ == TickMode::All) emit(m, loc, 'D', side, price, shares);
          else if (touched) emit_quote(m, b, loc, side);
        }
        break;
      }
      case 'U': {
        ++st_.replace;
        Order* o = map_.find(ref);
        if (!o) [[unlikely]] { ++st_.unknown_ref; return; }  // side unknown, so the new order cannot be placed either
        const uint32_t old_price = o->px_side & kPriceMask, side = o->px_side >> 31, old_qty = o->qty;
        map_.erase(o);
        bool touched = level_sub(b, side, old_price, old_qty);
        const uint64_t new_ref = be64(m + itch::oReplNewRef);
        const uint32_t shares = be32(m + itch::oReplShares), price = be32(m + itch::oReplPrice);
        if (new_ref == 0 || (price >> 31)) [[unlikely]] { ++st_.malformed; return; }
        touched |= add_order(b, new_ref, side, shares, price);
        if (mode_ != TickMode::None) {
          if (mode_ == TickMode::All) emit(m, loc, 'U', side, price, shares);
          else if (touched) emit_quote(m, b, loc, side);
        }
        break;
      }
      default:
        ++st_.ignored;
    }
  }

  // Load one resting order outside the message path (snapshot resync).
  void load_order(uint16_t loc, uint64_t ref, bool bid, uint32_t shares, uint32_t price) noexcept {
    if (loc >= nsym_ || ref == 0 || (price >> 31)) { ++st_.malformed; return; }
    add_order(books_[loc], ref, bid ? 0u : 1u, shares, price);
  }

  // Drop every order and level. Used when the publisher starts a new session.
  void clear() noexcept {
    map_.clear();
    std::memset(levels_, 0, size_t(nsym_) * 2 * kLevels * sizeof(uint32_t));
    reset_books();
  }

  // ---- inspection (off the hot path) ----
  uint32_t symbols() const noexcept { return nsym_; }
  size_t live_orders() const noexcept { return map_.size(); }
  size_t order_slots() const noexcept { return map_.capacity(); }
  const EngineStats& stats() const noexcept { return st_; }
  EngineStats& stats() noexcept { return st_; }
  uint32_t best_bid(uint32_t loc) const noexcept {
    const Book& b = books_[loc];
    return b.best[0] >= 0 ? price_at(b, b.best[0]) : 0;
  }
  uint32_t best_ask(uint32_t loc) const noexcept {
    const Book& b = books_[loc];
    return b.best[1] < kLevels ? price_at(b, b.best[1]) : 0;
  }
  uint64_t checksum(uint32_t loc) const noexcept { return checksum_of(books_[loc]); }
  // f(locate, side /*0 bid, 1 ask*/, price, qty) for every non-empty level.
  template <class F>
  void for_each_level(F&& f) const {
    for (uint32_t loc = 0; loc < nsym_; ++loc) {
      const Book& b = books_[loc];
      for (uint32_t side = 0; side < 2; ++side)
        for (int32_t i = 0; i < kLevels; ++i)
          if (b.q[side][i]) f(loc, side, price_at(b, i), b.q[side][i]);
    }
  }

 private:
  static constexpr uint32_t kPriceMask = 0x7FFFFFFFu;

  struct Book {
    uint32_t* q[2];   // aggregate quantity per level: q[0] bids, q[1] asks
    int32_t best[2];  // best bid level (-1 = none), best ask level (kLevels = none)
    int32_t lo, hi;   // lowest bid level and highest ask level used since the last clear
    int32_t base;     // tick number of level 0
    uint32_t based;   // base is set
  };

  void reset_books() noexcept {
    for (uint32_t s = 0; s < nsym_; ++s) {
      Book& b = books_[s];
      b.q[0] = levels_ + size_t(s) * 2 * kLevels;
      b.q[1] = b.q[0] + kLevels;
      b.best[0] = -1;
      b.best[1] = kLevels;
      b.lo = kLevels;
      b.hi = -1;
      b.base = 0;
      b.based = 0;
    }
  }
  static uint32_t price_at(const Book& b, int32_t idx) noexcept { return uint32_t(b.base + idx) * kTick; }

  // Ladder slot for a price, or -1 when it falls outside the window or off the
  // tick grid. Those orders still live in the order map; they are counted and
  // left out of the ladder. A production build would re-base the window.
  static int32_t level_of(const Book& b, uint32_t price) noexcept {
    const uint32_t tick = price / kTick;
    const int32_t idx = int32_t(tick) - b.base;
    return (uint32_t(idx) < uint32_t(kLevels) && tick * kTick == price) ? idx : -1;
  }

  // Returns true when the change touched the best level on that side.
  bool add_order(Book& b, uint64_t ref, uint32_t side, uint32_t shares, uint32_t price) noexcept {
    if (map_.full()) [[unlikely]] { ++st_.map_full; return false; }
    Order* o = map_.insert(ref);
    if (!o) [[unlikely]] { ++st_.dup_add; return false; }
    o->px_side = price | (side << 31);
    o->qty = shares;
    if (!b.based) [[unlikely]] {
      b.base = int32_t(price / kTick) - kLevels / 2;  // centre the window on the first price seen
      b.based = 1;
    }
    const int32_t idx = level_of(b, price);
    if (idx < 0) [[unlikely]] { ++st_.out_of_window; return false; }
    b.q[side][idx] += shares;
    if (side == 0) {
      if (idx < b.lo) b.lo = idx;
      if (idx >= b.best[0]) { b.best[0] = idx; return true; }
    } else {
      if (idx > b.hi) b.hi = idx;
      if (idx <= b.best[1]) { b.best[1] = idx; return true; }
    }
    return false;
  }

  bool level_sub(Book& b, uint32_t side, uint32_t price, uint32_t shares) noexcept {
    const int32_t idx = level_of(b, price);
    if (idx < 0) [[unlikely]] return false;
    uint32_t& q = b.q[side][idx];
    if (shares > q) [[unlikely]] { ++st_.level_underflow; shares = q; }  // never below zero
    q -= shares;
    if (idx != b.best[side]) return false;
    if (q == 0) {
      // The best level emptied: walk to the next non-empty one. Nothing lies
      // beyond lo/hi, so the walk is bounded by the range actually in use.
      const uint32_t* l = b.q[side];
      if (side == 0) {
        int32_t i = idx - 1;
        while (i >= b.lo && l[i] == 0) --i;
        b.best[0] = (i >= b.lo) ? i : -1;
      } else {
        int32_t i = idx + 1;
        while (i <= b.hi && l[i] == 0) ++i;
        b.best[1] = (i <= b.hi) ? i : kLevels;
      }
    }
    return true;
  }

  uint64_t checksum_of(const Book& b) const noexcept {
    uint64_t h = 0;
    for (int32_t i = b.lo; i <= b.best[0]; ++i)
      if (b.q[0][i]) h += level_hash(price_at(b, i), 0, b.q[0][i]);
    for (int32_t i = b.best[1]; i <= b.hi; ++i)
      if (b.q[1][i]) h += level_hash(price_at(b, i), 1, b.q[1][i]);
    return h;
  }

  void emit(const uint8_t* m, uint32_t loc, uint8_t type, uint32_t side, uint32_t price, uint32_t qty) noexcept {
    const Tick t{be48(m + itch::oTs), price, qty, uint16_t(loc), type, uint8_t(side ? 'S' : 'B')};
    if (!ticks_->push(t)) [[unlikely]] ++st_.tick_drops;
  }
  void emit_quote(const uint8_t* m, const Book& b, uint32_t loc, uint32_t side) noexcept {
    const int32_t idx = b.best[side];
    const bool has = side == 0 ? idx >= 0 : idx < kLevels;
    emit(m, loc, 'Q', side, has ? price_at(b, idx) : 0, has ? b.q[side][idx] : 0);
  }

  const uint32_t nsym_;
  OrderMap map_;
  uint32_t* const levels_;
  std::vector<Book> books_;
  EngineStats st_;
  TickQueue* ticks_ = nullptr;
  TickMode mode_ = TickMode::None;
  bool prefetch_ = true;
};

// Apply the message blocks of one packet in two passes over chunks of up to 64
// messages: frame, validate and prefetch, then apply. By the time pass 2
// reaches a message its order-map line is usually already in cache.
//
// `left` is the packet's message count and `skip` how many leading messages to
// step over (a packet that straddles the expected sequence number). Every
// length is checked before a field is read. Returns the number of messages
// framed past `skip`; `apply(m)` is called for each one the book handles.
template <class Apply>
inline uint32_t process_blocks(L2Engine& eng, const uint8_t* p, const uint8_t* end, uint32_t left, uint32_t skip,
                               Apply&& apply) noexcept {
  EngineStats& st = eng.stats();
  for (; skip && left; --skip, --left) {
    if (p + 2 > end) [[unlikely]] { ++st.malformed; return 0; }
    p += 2 + be16(p);
    if (p > end) [[unlikely]] { ++st.malformed; return 0; }
  }
  uint32_t framed = 0;
  const uint8_t* msg[64];
  while (left) {
    uint32_t n = 0;
    for (; n < 64 && left; --left) {  // pass 1: frame, validate, prefetch
      if (p + 2 > end) [[unlikely]] { ++st.malformed; left = 0; break; }
      const uint32_t l = be16(p);
      const uint8_t* m = p + 2;
      p = m + l;
      if (p > end) [[unlikely]] { ++st.malformed; left = 0; break; }
      ++framed;
      const uint32_t need = l ? itch::min_len(m[0]) : 0;
      if (need == 0) [[unlikely]] { ++st.ignored; continue; }       // not a type the book uses
      if (l < need) [[unlikely]] { ++st.malformed; continue; }      // too short for its type
      eng.prefetch(m);
      msg[n++] = m;
    }
    for (uint32_t i = 0; i < n; ++i) apply(msg[i]);  // pass 2: apply
  }
  return framed;
}

// One whole MoldUDP64 packet, header included.
inline uint32_t process_packet(L2Engine& eng, const uint8_t* pkt, uint32_t len, uint32_t skip) noexcept {
  if (len < mold::kHdr) [[unlikely]] return 0;
  return process_blocks(eng, pkt + mold::kHdr, pkt + len, mold::msgs(pkt), skip,
                        [&eng](const uint8_t* m) noexcept { eng.on_message(m); });
}

}  // namespace tf
