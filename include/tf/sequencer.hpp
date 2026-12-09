// Sequencing and gap recovery for a MoldUDP64 stream.
//
// Every packet from every source goes through on_packet(), and its sequence
// number alone decides what happens to it. The live line, a second line and
// unicast retransmissions are all treated the same way:
//
//   starts at expected        deliver, advance, drain stashed packets that now fit
//   entirely below expected   duplicate: drop and count
//   straddles expected        deliver only the messages not yet seen
//   starts above expected     open a gap, stash the packet, start the reorder timer
//   heartbeat above expected  open a gap with nothing to stash: a burst lost its tail
//
// Gap handling runs on timers (on_timer):
//   1. wait `reorder_wait_ns` before asking, since a reordered packet usually
//      arrives first and closes the gap with no request at all;
//   2. request from `expected` up to the first stashed packet, capped at
//      `max_request` messages;
//   3. a reply holds only what fits in one datagram, so each time a reply
//      advances `expected`, request the next range at once;
//   4. retry after `retry_ns` of silence; after `max_retries` give up and tell
//      the sink, which resyncs from a snapshot (reset) or abandons the range
//      (skip_gap).
//
// The stash is a fixed pool kept sorted by sequence number. A packet that does
// not fit is dropped and re-requested later, so memory can never grow.
//
// Sink:
//   void deliver(const uint8_t* pkt, uint32_t len, uint32_t skip);  // apply messages [skip, count)
//   void request(uint64_t first, uint16_t count);
//   void on_gap_open(uint64_t expected, uint64_t got, uint64_t now);
//   void on_gap_close(uint64_t now, uint64_t opened_at);
//   void on_unrecoverable(uint64_t expected, uint64_t upto, uint64_t now);
#pragma once
#include <cstdint>
#include <cstring>
#include "mem.hpp"
#include "wire.hpp"

namespace tf {

struct SeqConfig {
  uint64_t reorder_wait_ns = 500'000;
  uint64_t retry_ns = 50'000'000;
  unsigned max_retries = 5;
  uint32_t max_request = 1000;
};

template <class Sink>
class Sequencer {
 public:
  static constexpr uint32_t kStashSlots = 4096;
  static constexpr uint32_t kMaxPacket = 1500;

  explicit Sequencer(Sink& sink, SeqConfig cfg = {})
      : sink_(sink), cfg_(cfg), pool_(static_cast<Stashed*>(huge_alloc(sizeof(Stashed) * kStashSlots))) {
    reset(1);
  }
  Sequencer(const Sequencer&) = delete;
  Sequencer& operator=(const Sequencer&) = delete;

  // Forget everything; the next message wanted is `expected`.
  void reset(uint64_t expected) noexcept {
    expected_ = high_ = expected;
    gap_open_ = requested_ = gave_up_ = false;
    retries_ = 0;
    sb_ = se_ = 0;
    nfree_ = kStashSlots;
    for (uint32_t i = 0; i < kStashSlots; ++i) free_[i] = uint16_t(kStashSlots - 1 - i);
  }

  void on_packet(const uint8_t* pkt, uint32_t len, uint64_t now) noexcept {
    const uint64_t seq = mold::seq(pkt);
    const uint32_t n = mold::msgs(pkt);
    if (seq + n > high_) high_ = seq + n;  // furthest point the publisher is known to have reached
    if (seq == expected_) [[likely]] {
      if (n) {
        sink_.deliver(pkt, len, 0);
        expected_ += n;
      }
      if (gap_open_) [[unlikely]] after_progress(now);
    } else if (seq < expected_) {
      if (seq + n > expected_) {  // straddles: skip what we already have
        sink_.deliver(pkt, len, uint32_t(expected_ - seq));
        expected_ = seq + n;
        if (gap_open_) after_progress(now);
      } else if (n) {
        ++dups_;
      }
    } else {  // something is missing
      if (!gap_open_) open_gap(seq, now);
      if (n) stash(pkt, len, seq, n);
    }
  }

  void on_timer(uint64_t now) noexcept {
    if (!gap_open_ || gave_up_ || now < next_action_) return;
    if (requested_) {
      if (retries_ >= cfg_.max_retries) {
        gave_up_ = true;
        sink_.on_unrecoverable(expected_, gap_end(), now);
        return;
      }
      ++retries_;
    }
    send_request(now);
  }

  // Abandon the missing range and carry on from the next packet we hold.
  void skip_gap(uint64_t now) noexcept {
    if (!gap_open_) return;
    const uint64_t to = gap_end();
    skipped_ += to - expected_;
    expected_ = to;
    gave_up_ = requested_ = false;
    retries_ = 0;
    next_action_ = now + cfg_.reorder_wait_ns;
    after_progress(now);
  }

  uint64_t expected() const noexcept { return expected_; }
  bool gap_open() const noexcept { return gap_open_; }
  bool gave_up() const noexcept { return gave_up_; }
  // A request is out and its reply has not closed the gap yet.
  bool awaiting_reply() const noexcept { return gap_open_ && requested_ && !gave_up_; }
  uint64_t duplicates() const noexcept { return dups_; }
  uint64_t requests() const noexcept { return requests_; }
  uint64_t stash_drops() const noexcept { return stash_drops_; }
  uint64_t skipped() const noexcept { return skipped_; }
  uint32_t stashed() const noexcept { return se_ - sb_; }
  // How far behind the publisher we are while a gap is open, in messages.
  uint64_t gap_span() const noexcept { return gap_open_ ? high_ - expected_ : 0; }

 private:
  struct Stashed {
    uint64_t seq;
    uint32_t n;
    uint32_t len;
    uint8_t data[kMaxPacket];
  };

  void open_gap(uint64_t got, uint64_t now) noexcept {
    gap_open_ = true;
    requested_ = gave_up_ = false;
    retries_ = 0;
    gap_t0_ = now;
    next_action_ = now + cfg_.reorder_wait_ns;
    sink_.on_gap_open(expected_, got, now);
  }

  // First sequence number we already hold beyond the hole.
  uint64_t gap_end() const noexcept { return sb_ != se_ ? pool_[sorted_[sb_]].seq : high_; }

  void send_request(uint64_t now) noexcept {
    uint64_t cnt = gap_end() - expected_;
    if (cnt > cfg_.max_request) cnt = cfg_.max_request;
    if (cnt > 0xFFFE) cnt = 0xFFFE;
    sink_.request(expected_, uint16_t(cnt));
    ++requests_;
    requested_ = true;
    next_action_ = now + cfg_.retry_ns;
  }

  // `expected_` moved while a gap was open: deliver stashed packets that now
  // fit, then either close the gap or go straight back for the next range.
  void after_progress(uint64_t now) noexcept {
    while (sb_ != se_) {
      const uint16_t id = sorted_[sb_];
      Stashed& s = pool_[id];
      if (s.seq > expected_) break;
      if (s.seq + s.n > expected_) {
        sink_.deliver(s.data, s.len, uint32_t(expected_ - s.seq));
        expected_ = s.seq + s.n;
      }
      free_[nfree_++] = id;
      ++sb_;
    }
    if (sb_ == se_) sb_ = se_ = 0;
    if (expected_ >= high_) {
      gap_open_ = requested_ = gave_up_ = false;
      retries_ = 0;
      sink_.on_gap_close(now, gap_t0_);
    } else if (requested_) {
      retries_ = 0;
      send_request(now);
    }
  }

  void stash(const uint8_t* pkt, uint32_t len, uint64_t seq, uint32_t n) noexcept {
    if (len > kMaxPacket) { ++stash_drops_; return; }
    // Packets nearly always arrive in order, so search from the back.
    uint32_t pos = se_;
    while (pos > sb_ && pool_[sorted_[pos - 1]].seq > seq) --pos;
    if (pos > sb_ && pool_[sorted_[pos - 1]].seq == seq) { ++dups_; return; }
    if (nfree_ == 0) { ++stash_drops_; return; }  // full: drop it, it will be re-requested
    if (se_ == 2 * kStashSlots) {  // out of room at the back: slide the live range to the front
      std::memmove(sorted_, sorted_ + sb_, (se_ - sb_) * sizeof(uint16_t));
      pos -= sb_;
      se_ -= sb_;
      sb_ = 0;
    }
    std::memmove(sorted_ + pos + 1, sorted_ + pos, (se_ - pos) * sizeof(uint16_t));
    const uint16_t id = free_[--nfree_];
    Stashed& s = pool_[id];
    s.seq = seq;
    s.n = n;
    s.len = len;
    std::memcpy(s.data, pkt, len);
    sorted_[pos] = id;
    ++se_;
  }

  Sink& sink_;
  const SeqConfig cfg_;
  uint64_t expected_ = 1, high_ = 1;
  bool gap_open_ = false, requested_ = false, gave_up_ = false;
  unsigned retries_ = 0;
  uint64_t gap_t0_ = 0, next_action_ = 0;
  uint64_t dups_ = 0, requests_ = 0, stash_drops_ = 0, skipped_ = 0;

  Stashed* const pool_;
  uint16_t free_[kStashSlots];
  uint32_t nfree_ = 0;
  uint16_t sorted_[2 * kStashSlots];  // pool ids for sorted_[sb_, se_), ascending by sequence number
  uint32_t sb_ = 0, se_ = 0;
};

}  // namespace tf
