// Offline order-flow generator. Generate once, replay forever.
//
// One cycle = ramp (build up to `target_live` resting orders)
//           + steady state (add / delete / replace / execute / cancel mix)
//           + drain (delete everything).
// The book is empty at both ends, so the simulator can loop the same bytes and
// only has to write a fresh sequence number in front of each packet.
//
// The generator keeps a real price-time book per symbol:
//   - adds are passive and clamped so the book never crosses;
//   - executions hit the oldest order at the best level (price-time priority),
//     on the side a drifting fair value has made stale;
//   - cancels, deletes and replaces pick a uniformly random live order. Real
//     feeds mostly cancel recent orders, so this is the unfriendly case for
//     the handler's cache.
//
// Every `chk_every` messages it also states the checksum of one symbol's book
// (round-robin) in a 'k' message, so a handler can prove at full speed that
// its book still matches the publisher's.
//
// The cycle is stored as message blocks only. MoldUDP64 headers are written at
// send time, so the cycle itself is immutable and can be read by the sender,
// the re-request server and the snapshot server at once without a data race.
#pragma once
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <vector>
#include "wire.hpp"

namespace tf {

struct GenConfig {
  uint32_t symbols = 256;
  uint64_t steady_msgs = 16'000'000;
  uint32_t target_live = 500'000;
  uint64_t seed = 42;
  uint32_t max_datagram = uint32_t(mold::kMaxDatagram);  // UDP payload budget, header included
  uint32_t chk_every = 4096;                             // messages between book checksums, 0 = none
};

struct PacketIdx {
  uint64_t off;    // offset of this packet's first block in Cycle::blocks
  uint64_t first;  // index within the cycle of this packet's first message
  uint16_t len;    // bytes of blocks
  uint16_t count;  // messages
};

struct Cycle {
  std::vector<uint8_t> blocks;  // [len:2][message] ... for the whole cycle
  std::vector<PacketIdx> pkts;
  uint64_t msgs = 0;
  uint32_t peak_live = 0;
  size_t steady_begin = 0, steady_end = 0;  // packet range of the steady-state phase
  uint64_t steady_msgs = 0;
  uint64_t n_add = 0, n_exec = 0, n_cancel = 0, n_del = 0, n_repl = 0, n_chk = 0;
  uint64_t crossed = 0;  // self-check: times the generator's book was crossed (must be 0)

  const uint8_t* body(size_t i) const noexcept { return blocks.data() + pkts[i].off; }

  // Write packet `i` as a complete datagram. Returns its length.
  size_t datagram(size_t i, const uint8_t* session10, uint64_t first_seq, uint8_t* out) const noexcept {
    const PacketIdx& p = pkts[i];
    mold::put_header(out, session10, first_seq, p.count);
    std::memcpy(out + mold::kHdr, body(i), p.len);
    return mold::kHdr + p.len;
  }
  // Index of the packet that holds cycle message `m`.
  size_t packet_of(uint64_t m) const noexcept {
    size_t lo = 0, hi = pkts.size();
    while (hi - lo > 1) {
      const size_t mid = (lo + hi) / 2;
      if (pkts[mid].first <= m) lo = mid; else hi = mid;
    }
    return lo;
  }
  // f(message, length) for cycle messages [from, to), in order.
  template <class F>
  void for_each_msg(uint64_t from, uint64_t to, F&& f) const {
    if (from >= to) return;
    size_t pi = packet_of(from);
    uint64_t idx = pkts[pi].first;
    for (; pi < pkts.size() && idx < to; ++pi) {
      const uint8_t* q = body(pi);
      for (uint32_t k = 0; k < pkts[pi].count && idx < to; ++k, ++idx) {
        const uint32_t l = be16(q);
        if (idx >= from) f(q + 2, l);
        q += 2 + l;
      }
    }
  }
};

class Rng {  // xorshift64*
 public:
  explicit Rng(uint64_t seed) : s_(seed * 0x9E3779B97F4A7C15ull + 0x1F83D9ABFB41BD6Bull) {
    if (!s_) s_ = 1;
  }
  uint64_t next() noexcept {
    s_ ^= s_ >> 12;
    s_ ^= s_ << 25;
    s_ ^= s_ >> 27;
    return s_ * 0x2545F4914F6CDD1Dull;
  }
  uint32_t below(uint32_t n) noexcept { return uint32_t((uint64_t(uint32_t(next() >> 32)) * n) >> 32); }

 private:
  uint64_t s_;
};

namespace detail {

constexpr uint32_t kNil = 0xFFFFFFFFu;
constexpr int32_t kGenLevels = 4096;
constexpr int32_t kMaxOffset = 400;   // furthest an order is placed from fair value, in ticks
constexpr int32_t kMaxDrift = 1200;   // furthest fair value wanders from its start, in ticks
constexpr uint32_t kCent = 100;       // one tick in ITCH price units

struct GOrder {
  uint64_t ref;
  uint32_t qty;
  int32_t lvl;
  uint32_t prev, next;  // FIFO at the price level: time priority
  uint32_t live_pos;
  uint16_t loc;
  uint8_t side;         // 0 bid, 1 ask
};
struct GLevel {
  uint32_t head = kNil, tail = kNil, qty = 0;
};
struct GSym {
  int32_t base = 0, fv = 0, fv0 = 0;
  int32_t best[2] = {-1, kGenLevels};
  int32_t lo = kGenLevels, hi = -1;
  char name[8];
};

// The publisher-side book: price-time priority per symbol.
class GenBook {
 public:
  GenBook(uint32_t symbols, uint32_t reserve_orders, Rng& rng)
      : syms_(symbols), levels_(size_t(symbols) * 2 * kGenLevels) {
    pool_.reserve(size_t(reserve_orders) + 4096);
    live_.reserve(size_t(reserve_orders) + 4096);
    for (uint32_t s = 0; s < symbols; ++s) {
      GSym& y = syms_[s];
      y.fv0 = y.fv = int32_t(5000 + rng.below(45000));  // $50.00 .. $500.00
      y.base = y.fv0 - kGenLevels / 2;
      itch::stock_name(uint16_t(s), y.name);
    }
  }

  size_t live() const noexcept { return live_.size(); }
  GOrder& order(uint32_t oi) noexcept { return pool_[oi]; }
  uint32_t live_at(size_t pos) const noexcept { return live_[pos]; }
  GSym& sym(uint32_t s) noexcept { return syms_[s]; }
  uint32_t price(const GSym& y, int32_t lvl) const noexcept { return uint32_t(y.base + lvl) * kCent; }
  bool crossed(uint32_t s) const noexcept {
    const GSym& y = syms_[s];
    return y.best[0] >= 0 && y.best[1] < kGenLevels && y.best[0] >= y.best[1];
  }

  // Level for a new passive order `off` ticks behind fair value, pulled back
  // if needed so it rests strictly behind the opposite best: never crosses.
  int32_t passive_level(const GSym& y, uint32_t side, int32_t off) const noexcept {
    int32_t lvl = (y.fv - y.base) + (side == 0 ? -off : off);
    if (side == 0 && y.best[1] < kGenLevels && lvl >= y.best[1]) lvl = y.best[1] - 1;
    if (side == 1 && y.best[0] >= 0 && lvl <= y.best[0]) lvl = y.best[0] + 1;
    return lvl;
  }

  uint32_t insert(uint64_t ref, uint16_t loc, uint32_t side, int32_t lvl, uint32_t qty) {
    uint32_t oi;
    if (!free_.empty()) { oi = free_.back(); free_.pop_back(); }
    else { oi = uint32_t(pool_.size()); pool_.emplace_back(); }
    GOrder& o = pool_[oi];
    o.ref = ref; o.qty = qty; o.lvl = lvl; o.loc = loc; o.side = uint8_t(side);
    o.live_pos = uint32_t(live_.size());
    live_.push_back(oi);
    link(oi);
    return oi;
  }
  // Take `qty` off an order; removes it when nothing is left.
  void reduce(uint32_t oi, uint32_t qty) {
    GOrder& o = pool_[oi];
    level(o.loc, o.side, o.lvl).qty -= qty;
    o.qty -= qty;
    if (o.qty == 0) { unlink(oi); retire(oi); }
    else fix_best_after_reduce(o);
  }
  void remove(uint32_t oi) {
    GOrder& o = pool_[oi];
    level(o.loc, o.side, o.lvl).qty -= o.qty;
    o.qty = 0;
    unlink(oi);
    retire(oi);
  }
  // Cancel-replace: same slot in the live list, new reference, back of the new queue.
  void replace(uint32_t oi, uint64_t new_ref, int32_t lvl, uint32_t qty) {
    GOrder& o = pool_[oi];
    level(o.loc, o.side, o.lvl).qty -= o.qty;
    o.qty = 0;
    unlink(oi);
    o.ref = new_ref; o.lvl = lvl; o.qty = qty;
    link(oi);
  }
  // Oldest order at the best level of `side`: the one an aggressor hits first.
  uint32_t front_of_book(uint32_t s, uint32_t side) const noexcept {
    const GSym& y = syms_[s];
    const int32_t b = y.best[side];
    if (side == 0 ? b < 0 : b >= kGenLevels) return kNil;
    return levels_[(size_t(s) * 2 + side) * kGenLevels + size_t(b)].head;
  }
  uint64_t checksum(uint32_t s) const noexcept {
    const GSym& y = syms_[s];
    const GLevel* bid = &levels_[size_t(s) * 2 * kGenLevels];
    const GLevel* ask = bid + kGenLevels;
    uint64_t h = 0;
    for (int32_t i = y.lo; i <= y.best[0]; ++i)
      if (bid[i].qty) h += level_hash(price(y, i), 0, bid[i].qty);
    for (int32_t i = y.best[1]; i <= y.hi; ++i)
      if (ask[i].qty) h += level_hash(price(y, i), 1, ask[i].qty);
    return h;
  }

 private:
  GLevel& level(uint32_t s, uint32_t side, int32_t lvl) noexcept {
    return levels_[(size_t(s) * 2 + side) * kGenLevels + size_t(lvl)];
  }
  void link(uint32_t oi) noexcept {
    GOrder& o = pool_[oi];
    GLevel& l = level(o.loc, o.side, o.lvl);
    o.prev = l.tail;
    o.next = kNil;
    if (l.tail != kNil) pool_[l.tail].next = oi; else l.head = oi;
    l.tail = oi;
    l.qty += o.qty;
    GSym& y = syms_[o.loc];
    if (o.side == 0) {
      if (o.lvl < y.lo) y.lo = o.lvl;
      if (o.lvl > y.best[0]) y.best[0] = o.lvl;
    } else {
      if (o.lvl > y.hi) y.hi = o.lvl;
      if (o.lvl < y.best[1]) y.best[1] = o.lvl;
    }
  }
  void unlink(uint32_t oi) noexcept {
    GOrder& o = pool_[oi];
    GLevel& l = level(o.loc, o.side, o.lvl);
    if (o.prev != kNil) pool_[o.prev].next = o.next; else l.head = o.next;
    if (o.next != kNil) pool_[o.next].prev = o.prev; else l.tail = o.prev;
    fix_best_after_reduce(o);
  }
  void fix_best_after_reduce(const GOrder& o) noexcept {
    GSym& y = syms_[o.loc];
    if (o.lvl != y.best[o.side] || level(o.loc, o.side, o.lvl).qty != 0) return;
    const GLevel* l = &levels_[(size_t(o.loc) * 2 + o.side) * kGenLevels];
    if (o.side == 0) {
      int32_t i = o.lvl - 1;
      while (i >= y.lo && l[i].qty == 0) --i;
      y.best[0] = (i >= y.lo) ? i : -1;
    } else {
      int32_t i = o.lvl + 1;
      while (i <= y.hi && l[i].qty == 0) ++i;
      y.best[1] = (i <= y.hi) ? i : kGenLevels;
    }
  }
  void retire(uint32_t oi) noexcept {
    const uint32_t pos = pool_[oi].live_pos;
    const uint32_t last = live_.back();
    live_[pos] = last;
    pool_[last].live_pos = pos;
    live_.pop_back();
    free_.push_back(oi);
  }

  std::vector<GSym> syms_;
  std::vector<GLevel> levels_;
  std::vector<GOrder> pool_;
  std::vector<uint32_t> free_, live_;
};

}  // namespace detail

inline Cycle generate(const GenConfig& c) {
  using namespace detail;
  Rng rng(c.seed);
  GenBook book(c.symbols, c.target_live, rng);

  Cycle cy;
  const uint64_t est_msgs = c.steady_msgs + 3ull * c.target_live;
  cy.blocks.reserve(size_t(est_msgs * 33 + (1u << 20)));
  const uint32_t max_body = c.max_datagram - uint32_t(mold::kHdr);
  cy.pkts.reserve(size_t(est_msgs * 33 / max_body) + 64);

  uint64_t pkt_off = 0, pkt_first = 0;
  uint32_t pkt_len = 0, pkt_count = 0;
  auto flush = [&] {
    if (pkt_count) cy.pkts.push_back(PacketIdx{pkt_off, pkt_first, uint16_t(pkt_len), uint16_t(pkt_count)});
    pkt_off = cy.blocks.size();
    pkt_first = cy.msgs;
    pkt_len = 0;
    pkt_count = 0;
  };
  auto emit = [&](const uint8_t* m, size_t l) {
    if (pkt_len + 2 + l > max_body) flush();
    uint8_t lp[2];
    put16(lp, uint16_t(l));
    cy.blocks.insert(cy.blocks.end(), lp, lp + 2);
    cy.blocks.insert(cy.blocks.end(), m, m + l);
    pkt_len += uint32_t(2 + l);
    ++pkt_count;
    ++cy.msgs;
  };

  uint64_t next_ref = 1, match = 1;
  uint64_t ts = 34'200ull * 1'000'000'000ull;  // 09:30:00.000000000
  uint8_t m[64];
  uint32_t since_chk = 0, chk_sym = 0;

  auto offset = [&] {
    int32_t off = 1;
    while (off < kMaxOffset && rng.below(8) != 0) ++off;  // geometric: mean about 8 ticks, long tail
    return off;
  };
  auto random_live = [&] { return book.live_at(rng.below(uint32_t(book.live()))); };

  auto add = [&] {
    const uint16_t loc = uint16_t(rng.below(c.symbols));
    const uint32_t side = rng.below(2);
    const uint32_t qty = 100 * (1 + rng.below(10));
    GSym& y = book.sym(loc);
    const int32_t lvl = book.passive_level(y, side, offset());
    const uint64_t ref = next_ref++;
    emit(m, itch::enc_add(m, loc, ts, ref, side == 0, qty, y.name, book.price(y, lvl)));
    book.insert(ref, loc, side, lvl, qty);
    ++cy.n_add;
    if (book.live() > cy.peak_live) cy.peak_live = uint32_t(book.live());
  };
  auto del = [&](uint32_t oi) {
    const GOrder& o = book.order(oi);
    emit(m, itch::enc_delete(m, o.loc, ts, o.ref));
    book.remove(oi);
    ++cy.n_del;
  };
  auto exec = [&] {
    // Choose the symbol by liquidity, then trade where the book says a trade
    // would happen: against the side fair value has moved through, at the touch.
    const GOrder& pick = book.order(random_live());
    const uint32_t s = pick.loc;
    const GSym& y = book.sym(s);
    const int32_t fv = y.fv - y.base;
    uint32_t side = pick.side;
    if (y.best[1] < kGenLevels && y.best[1] <= fv) side = 1;
    else if (y.best[0] >= 0 && y.best[0] >= fv) side = 0;
    const uint32_t oi = book.front_of_book(s, side);
    const GOrder& o = book.order(oi);
    const uint32_t q = rng.below(2) ? o.qty : 100 * (1 + rng.below(o.qty / 100));
    emit(m, itch::enc_exec(m, o.loc, ts, o.ref, q, match++));
    book.reduce(oi, q);
    ++cy.n_exec;
  };
  auto cancel = [&] {
    const uint32_t oi = random_live();
    const GOrder& o = book.order(oi);
    if (o.qty <= 100) { del(oi); return; }
    emit(m, itch::enc_cancel(m, o.loc, ts, o.ref, 100));
    book.reduce(oi, 100);
    ++cy.n_cancel;
  };
  auto replace = [&] {
    const uint32_t oi = random_live();
    const GOrder& o = book.order(oi);
    GSym& y = book.sym(o.loc);
    const uint32_t qty = 100 * (1 + rng.below(10));
    const uint64_t new_ref = next_ref++;
    // Same side as before, so only the opposite best constrains the new price.
    const int32_t lvl = book.passive_level(y, o.side, offset());
    emit(m, itch::enc_replace(m, o.loc, ts, o.ref, new_ref, qty, book.price(y, lvl)));
    book.replace(oi, new_ref, lvl, qty);  // new reference, back of the new queue
    ++cy.n_repl;
  };
  auto after_op = [&] {
    // Fair value drifts a tick now and then; that is what makes one side stale
    // and gives executions a direction.
    if (rng.below(64) == 0) {
      GSym& y = book.sym(rng.below(c.symbols));
      y.fv += rng.below(2) ? 1 : -1;
      y.fv = std::clamp(y.fv, y.fv0 - kMaxDrift, y.fv0 + kMaxDrift);
    }
    if (c.chk_every && ++since_chk >= c.chk_every) {
      since_chk = 0;
      emit(m, itch::enc_checksum(m, uint16_t(chk_sym), ts, book.checksum(chk_sym)));
      ++cy.n_chk;
      if (book.crossed(chk_sym)) ++cy.crossed;
      chk_sym = (chk_sym + 1) % c.symbols;
    }
  };

  // ramp
  while (book.live() < c.target_live) {
    ts += 100 + rng.below(100);
    if (book.live() == 0 || rng.below(100) < 85) add(); else del(random_live());
    after_op();
  }
  flush();
  cy.steady_begin = cy.pkts.size();
  const uint64_t msgs_before = cy.msgs;

  // steady state, nudged a few points either way to hold the live-order count at the target
  for (uint64_t n = 0; n < c.steady_msgs; ++n) {
    ts += 100 + rng.below(100);
    const bool grow = book.live() < c.target_live;
    const uint32_t a = grow ? 46 : 41, d = a + (grow ? 32 : 37);
    const uint32_t r = rng.below(100);
    if (book.live() == 0 || r < a) add();
    else if (r < d) del(random_live());
    else if (r < d + 7) exec();
    else if (r < d + 12) cancel();
    else replace();
    after_op();
  }
  flush();
  cy.steady_end = cy.pkts.size();
  cy.steady_msgs = cy.msgs - msgs_before;

  // drain: delete everything, newest first, then state every (now empty) book once
  while (book.live()) {
    ts += 100;
    del(book.live_at(book.live() - 1));
  }
  if (c.chk_every)
    for (uint32_t s = 0; s < c.symbols; ++s) {
      emit(m, itch::enc_checksum(m, uint16_t(s), ts, book.checksum(s)));
      ++cy.n_chk;
    }
  flush();
  return cy;
}

inline void print_cycle(const Cycle& cy) {
  std::printf("cycle: %llu msgs in %zu packets (%.1f msgs/pkt, %.1f wire bytes/msg incl. framing), peak live orders %u\n",
              (unsigned long long)cy.msgs, cy.pkts.size(), double(cy.msgs) / double(cy.pkts.size()),
              double(cy.blocks.size() + cy.pkts.size() * mold::kHdr) / double(cy.msgs), cy.peak_live);
  const double t = double(cy.n_add + cy.n_del + cy.n_exec + cy.n_cancel + cy.n_repl);
  std::printf("mix:   add %.1f%%  delete %.1f%%  replace %.1f%%  execute %.1f%%  cancel %.1f%%  (+%llu book checksums, crossed books %llu)\n",
              100.0 * double(cy.n_add) / t, 100.0 * double(cy.n_del) / t, 100.0 * double(cy.n_repl) / t,
              100.0 * double(cy.n_exec) / t, 100.0 * double(cy.n_cancel) / t, (unsigned long long)cy.n_chk,
              (unsigned long long)cy.crossed);
}

}  // namespace tf
