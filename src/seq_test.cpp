// Step 5 gate: the sequencer against a simulated network.
//
// A discrete-event simulation with its own clock drives Sequencer through
// seven cases: clean, 1% random loss, a 300-packet burst, reordering,
// duplicates, tail loss found by heartbeat, and a lost reply. Each must
// deliver every message exactly once and in order. Two more cases check the
// edges: a burst larger than the stash, and a re-request server that never
// answers (give up, skip, carry on).
//
// Each message's payload is its own sequence number, so the sink can tell
// exactly what it was given. Packets carry a varying number of messages and
// replies start mid-packet, so the straddle path is exercised constantly.
#include <cstdio>
#include <map>
#include <vector>
#include "tf/gen.hpp"
#include "tf/sequencer.hpp"

using namespace tf;

namespace {

constexpr uint64_t kUs = 1000, kMs = 1'000'000;
constexpr uint64_t kSpacing = 20 * kUs;  // live packet spacing
constexpr uint64_t kRtt = 100 * kUs;     // request -> reply

struct Case {
  const char* name;
  size_t npk = 5000;           // live packets, each of 1..40 messages
  double loss = 0;             // probability a live packet is lost
  size_t burst_at = 0, burst_len = 0;
  size_t swap_every = 0;       // delay every Nth packet past the next one
  size_t dup_every = 0;
  size_t tail_loss = 0;        // lose the last N packets
  bool lose_first_reply = false;
  bool server_silent = false;
  // expectations
  bool expect_requests = false, expect_no_requests = false, expect_gaps = false, expect_no_gaps = false;
};

struct Net;

struct TestSink {
  Net* net = nullptr;
  uint64_t next = 1, delivered = 0, errors = 0, jumped = 0;
  uint64_t gaps = 0, closes = 0, requests = 0, unrecoverable = 0;
  bool allow_jump = false, want_skip = false;

  void deliver(const uint8_t* pkt, uint32_t len, uint32_t skip) noexcept {
    const uint32_t n = mold::msgs(pkt);
    const uint8_t* p = pkt + mold::kHdr;
    for (uint32_t i = 0; i < n; ++i) {
      if (p + 10 > pkt + len || be16(p) != 8) { ++errors; return; }
      const uint64_t v = be64(p + 2);
      p += 10;
      if (i < skip) continue;
      if (v != next) {
        if (allow_jump && v > next) jumped += v - next; else ++errors;
      }
      next = v + 1;
      ++delivered;
    }
  }
  void request(uint64_t first, uint16_t count) noexcept;
  void on_gap_open(uint64_t, uint64_t, uint64_t) noexcept { ++gaps; }
  void on_gap_close(uint64_t, uint64_t) noexcept { ++closes; }
  void on_unrecoverable(uint64_t, uint64_t, uint64_t) noexcept { ++unrecoverable; want_skip = true; }
};

struct Net {
  std::multimap<uint64_t, std::vector<uint8_t>> events;  // delivery time -> datagram
  std::vector<uint64_t> first_seq;                        // first sequence number of live packet i
  std::vector<uint64_t> sent_at;                          // when live packet i was published
  uint64_t total = 0, now = 0;
  uint64_t replies = 0, replies_lost = 0, last_lost_first = 0;
  const Case* c = nullptr;
  uint8_t session[mold::kSession];

  std::vector<uint8_t> make(uint64_t first, uint32_t n) const {
    std::vector<uint8_t> d(mold::kHdr + size_t(n) * 10);
    mold::put_header(d.data(), session, first, uint16_t(n));
    for (uint32_t i = 0; i < n; ++i) {
      put16(d.data() + mold::kHdr + i * 10, 8);
      put64(d.data() + mold::kHdr + i * 10 + 2, first + i);
    }
    return d;
  }
  // Messages published so far: a re-request server cannot send what does not exist yet.
  uint64_t published() const {
    uint64_t upto = 1;
    for (size_t i = 0; i < first_seq.size() && sent_at[i] <= now; ++i)
      upto = (i + 1 < first_seq.size()) ? first_seq[i + 1] : total + 1;
    return upto;
  }
  void on_request(uint64_t first, uint16_t count) {
    if (c->server_silent) return;
    const uint64_t upto = published();
    if (first == 0 || first >= upto) return;
    uint64_t n = count;
    if (first + n > upto) n = upto - first;
    if (n > 138) n = 138;  // what fits in one 1,400-byte datagram
    if (c->lose_first_reply && first != last_lost_first) {  // the first reply for each range goes missing
      last_lost_first = first;
      ++replies_lost;
      return;
    }
    ++replies;
    events.emplace(now + kRtt, make(first, uint32_t(n)));
  }
};

void TestSink::request(uint64_t first, uint16_t count) noexcept {
  ++requests;
  net->on_request(first, count);
}

bool run(const Case& c) {
  Net net;
  net.c = &c;
  mold::make_session(net.session, 1);
  TestSink sink;
  sink.net = &net;
  sink.allow_jump = c.server_silent;
  Sequencer<TestSink> seq(sink);
  Rng rng(1234);

  const size_t npk = c.npk;
  uint64_t s = 1, dup_count = 0, lost_pkts = 0;
  for (size_t i = 0; i < npk; ++i) {
    const uint32_t n = 1 + rng.below(40);
    const uint64_t t = (i + 1) * kSpacing;
    net.first_seq.push_back(s);
    net.sent_at.push_back(t);
    bool lost = c.loss > 0 && rng.below(1'000'000) < uint32_t(c.loss * 1e6);
    if (c.burst_len && i >= c.burst_at && i < c.burst_at + c.burst_len) lost = true;
    if (c.tail_loss && i + c.tail_loss >= npk) lost = true;
    if (i == 0) lost = false;
    if (lost) ++lost_pkts;
    if (!lost) {
      uint64_t when = t + 5 * kUs;
      if (c.swap_every && i % c.swap_every == 0) when += kSpacing + 2 * kUs;  // arrives just after the next packet
      net.events.emplace(when, net.make(s, n));
      if (c.dup_every && i % c.dup_every == 0) { net.events.emplace(when + kUs, net.make(s, n)); ++dup_count; }
    }
    s += n;
  }
  net.total = s - 1;
  const uint64_t feed_end = (npk + 1) * kSpacing;
  // Heartbeats carry the next sequence number: this is how tail loss is found.
  for (int i = 1; i <= 400; ++i) net.events.emplace(feed_end + uint64_t(i) * kMs, net.make(s, 0));

  const uint64_t hard_stop = feed_end + 120'000 * kMs;
  for (net.now = 0; net.now < hard_stop; net.now += 10 * kUs) {
    while (!net.events.empty() && net.events.begin()->first <= net.now) {
      const std::vector<uint8_t> d = std::move(net.events.begin()->second);
      net.events.erase(net.events.begin());
      seq.on_packet(d.data(), uint32_t(d.size()), net.now);
    }
    seq.on_timer(net.now);
    if (sink.want_skip) { sink.want_skip = false; seq.skip_gap(net.now); }
    if (net.now > feed_end + 450 * kMs && !seq.gap_open() && net.events.empty()) break;
  }

  bool ok = sink.errors == 0 && !seq.gap_open() && sink.next == net.total + 1;
  if (c.server_silent) ok = ok && sink.unrecoverable > 0 && sink.jumped == seq.skipped() && sink.delivered + sink.jumped == net.total;
  else ok = ok && sink.delivered == net.total && sink.unrecoverable == 0;
  if (c.expect_requests) ok = ok && sink.requests > 0;
  if (c.expect_no_requests) ok = ok && sink.requests == 0;
  if (c.expect_gaps) ok = ok && sink.gaps > 0 && sink.gaps == sink.closes;
  if (c.expect_no_gaps) ok = ok && sink.gaps == 0;
  if (c.dup_every) ok = ok && seq.duplicates() == dup_count;
  if (c.lose_first_reply) ok = ok && net.replies_lost > 0 && sink.requests > net.replies;
  if (c.burst_len > 4096) ok = ok && seq.stash_drops() > 0;

  std::printf("%-34s %s  msgs %llu/%llu  lost pkts %llu  gaps %llu  requests %llu  replies %llu (+%llu lost)  dups %llu  "
              "stash drops %llu  skipped %llu\n",
              c.name, ok ? "ok  " : "FAIL", (unsigned long long)sink.delivered, (unsigned long long)net.total,
              (unsigned long long)lost_pkts, (unsigned long long)sink.gaps, (unsigned long long)sink.requests,
              (unsigned long long)net.replies, (unsigned long long)net.replies_lost, (unsigned long long)seq.duplicates(),
              (unsigned long long)seq.stash_drops(), (unsigned long long)seq.skipped());
  return ok;
}

}  // namespace

int main() {
  std::vector<Case> cases;
  { Case c{"1 clean"}; c.expect_no_gaps = c.expect_no_requests = true; cases.push_back(c); }
  { Case c{"2 random loss 1%"}; c.loss = 0.01; c.expect_gaps = c.expect_requests = true; cases.push_back(c); }
  { Case c{"3 burst of 300 packets"}; c.burst_at = 1000; c.burst_len = 300; c.expect_gaps = c.expect_requests = true; cases.push_back(c); }
  { Case c{"4 reordering"}; c.swap_every = 50; c.expect_gaps = c.expect_no_requests = true; cases.push_back(c); }
  { Case c{"5 duplicates"}; c.dup_every = 20; c.expect_no_gaps = c.expect_no_requests = true; cases.push_back(c); }
  { Case c{"6 tail loss found by heartbeat"}; c.tail_loss = 5; c.expect_gaps = c.expect_requests = true; cases.push_back(c); }
  { Case c{"7 lost reply"}; c.loss = 0.002; c.lose_first_reply = true; c.expect_gaps = c.expect_requests = true; cases.push_back(c); }
  // 8,000 packets lost: by the time they are recovered, more than 4,096 live packets have arrived behind them.
  { Case c{"+ burst larger than the stash"}; c.npk = 18000; c.burst_at = 200; c.burst_len = 8000; c.expect_gaps = c.expect_requests = true; cases.push_back(c); }
  { Case c{"+ server silent: give up and skip"}; c.burst_at = 1000; c.burst_len = 50; c.server_silent = true; c.expect_requests = true; cases.push_back(c); }

  int failed = 0;
  for (const Case& c : cases) failed += run(c) ? 0 : 1;
  std::printf(failed ? "seq_test: %d FAILED\n" : "seq_test: all passed (every message delivered exactly once, in order)\n", failed);
  return failed ? 1 : 0;
}
