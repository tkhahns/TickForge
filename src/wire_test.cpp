// Step 1 gate: the wire format round-trips, a generated cycle ends with an
// empty book, and the order map behaves like a reference map under churn.
#include <cstdio>
#include <cstdlib>
#include <unordered_map>
#include <vector>
#include "tf/book.hpp"
#include "tf/gen.hpp"
#include "tf/order_map.hpp"
#include "tf/wire.hpp"

using namespace tf;

static int g_fail = 0;
#define CHECK(cond)                                                              \
  do {                                                                           \
    if (!(cond)) { std::printf("  FAIL %s:%d  %s\n", __FILE__, __LINE__, #cond); ++g_fail; } \
  } while (0)

static void test_round_trip() {
  uint8_t m[64];
  itch::Msg d;
  const uint64_t ts = 34'200'123'456'789ull;  // needs all 48 bits of the timestamp

  size_t l = itch::enc_add(m, 513, ts, 0x1122334455667788ull, true, 700, "TF000513", 1234500);
  CHECK(l == 36 && itch::decode(m, l, d));
  CHECK(d.type == 'A' && d.locate == 513 && d.ts == ts && d.ref == 0x1122334455667788ull);
  CHECK(d.side == 'B' && d.shares == 700 && d.price == 1234500);
  CHECK(std::memcmp(m + itch::oAddStock, "TF000513", 8) == 0);
  CHECK(be32(m + 32) == 1234500);  // the guide's example: 'A' price at offset 32, 1234500 = $123.45

  l = itch::enc_add(m, 7, ts, 9, false, 100, "TF000007", 99);
  CHECK(itch::decode(m, l, d) && d.side == 'S');

  l = itch::enc_exec(m, 2, ts, 77, 300, 0xABCDEF0102030405ull);
  CHECK(l == 31 && itch::decode(m, l, d));
  CHECK(d.type == 'E' && d.locate == 2 && d.ref == 77 && d.shares == 300 && d.match == 0xABCDEF0102030405ull);

  l = itch::enc_cancel(m, 3, ts, 78, 100);
  CHECK(l == 23 && itch::decode(m, l, d) && d.type == 'X' && d.ref == 78 && d.shares == 100);

  l = itch::enc_delete(m, 4, ts, 79);
  CHECK(l == 19 && itch::decode(m, l, d) && d.type == 'D' && d.ref == 79 && d.locate == 4);

  l = itch::enc_replace(m, 5, ts, 80, 81, 900, 5550000);
  CHECK(l == 35 && itch::decode(m, l, d));
  CHECK(d.type == 'U' && d.ref == 80 && d.new_ref == 81 && d.shares == 900 && d.price == 5550000);

  l = itch::enc_checksum(m, 6, ts, 0xFEEDFACECAFEBEEFull);
  CHECK(l == 19 && itch::decode(m, l, d) && d.type == 'k' && d.ref == 0xFEEDFACECAFEBEEFull);

  // short and unknown messages are refused, never read past
  CHECK(!itch::decode(m, 18, d));
  m[0] = 'Z';
  CHECK(!itch::decode(m, 40, d));
  CHECK(itch::min_len('A') == 36 && itch::min_len('E') == 31 && itch::min_len('X') == 23 && itch::min_len('D') == 19 &&
        itch::min_len('U') == 35 && itch::min_len('?') == 0);

  // MoldUDP64 header
  uint8_t h[mold::kHdr], session[mold::kSession];
  mold::make_session(session, 42);
  CHECK(std::memcmp(session, "TF00000042", 10) == 0);
  mold::put_header(h, session, 0x0102030405060708ull, 45);
  CHECK(std::memcmp(h, "TF00000042", 10) == 0 && mold::seq(h) == 0x0102030405060708ull && mold::count(h) == 45);
  CHECK(h[10] == 0x01 && h[17] == 0x08 && h[18] == 0 && h[19] == 45);  // big-endian on the wire
  mold::put_header(h, session, 9, mold::kEndOfSession);
  CHECK(mold::msgs(h) == 0);  // end of session consumes no sequence numbers
  std::printf("round trip            ok\n");
}

static void test_cycle() {
  GenConfig gc;
  gc.symbols = 32;
  gc.target_live = 5000;
  gc.steady_msgs = 200'000;
  gc.chk_every = 512;
  const Cycle cy = generate(gc);
  CHECK(cy.crossed == 0);
  CHECK(cy.peak_live >= gc.target_live);

  // packet index is consistent and every packet fits the datagram budget
  uint64_t first = 0;
  for (const PacketIdx& p : cy.pkts) {
    CHECK(p.first == first);
    CHECK(p.len + mold::kHdr <= mold::kMaxDatagram);
    CHECK(p.count > 0);
    first += p.count;
  }
  CHECK(first == cy.msgs);
  CHECK(cy.packet_of(0) == 0 && cy.packet_of(cy.msgs - 1) == cy.pkts.size() - 1);

  // replay through the engine: the book must be empty at the end of the cycle
  L2Engine eng(gc.symbols, 16);
  uint8_t session[mold::kSession], pkt[1500];
  mold::make_session(session, 1);
  uint64_t seq = 1, applied = 0;
  bool crossed_mid = false;
  for (size_t i = 0; i < cy.pkts.size(); ++i) {
    const size_t len = cy.datagram(i, session, seq, pkt);
    applied += process_packet(eng, pkt, uint32_t(len), 0);
    seq += cy.pkts[i].count;
    if (i == cy.steady_end - 1) {
      CHECK(eng.live_orders() > 0);
      for (uint32_t s = 0; s < gc.symbols; ++s)
        if (eng.best_bid(s) && eng.best_ask(s) && eng.best_bid(s) >= eng.best_ask(s)) crossed_mid = true;
    }
  }
  const EngineStats& st = eng.stats();
  CHECK(applied == cy.msgs);
  CHECK(!crossed_mid);
  CHECK(eng.live_orders() == 0);
  size_t levels = 0;
  eng.for_each_level([&](uint32_t, uint32_t, uint32_t, uint32_t) { ++levels; });
  CHECK(levels == 0);
  for (uint32_t s = 0; s < gc.symbols; ++s) CHECK(eng.best_bid(s) == 0 && eng.best_ask(s) == 0);
  CHECK(st.chk_bad == 0 && st.chk_ok == cy.n_chk && cy.n_chk > 0);
  CHECK(st.unknown_ref == 0 && st.out_of_window == 0 && st.malformed == 0 && st.dup_add == 0 && st.overfill == 0 &&
        st.level_underflow == 0 && st.ignored == 0);
  CHECK(st.add == cy.n_add && st.del == cy.n_del && st.exec == cy.n_exec && st.cancel == cy.n_cancel && st.replace == cy.n_repl);

  // a second lap over the same bytes also ends empty: the cycle can loop forever
  for (size_t i = 0; i < cy.pkts.size(); ++i) {
    const size_t len = cy.datagram(i, session, seq, pkt);
    process_packet(eng, pkt, uint32_t(len), 0);
    seq += cy.pkts[i].count;
  }
  CHECK(eng.live_orders() == 0 && eng.stats().chk_bad == 0 && eng.stats().dup_add == 0);
  std::printf("generated cycle       ok   %llu msgs, %zu packets, peak %u live, %llu checksums verified, book empty at end\n",
              (unsigned long long)cy.msgs, cy.pkts.size(), cy.peak_live, (unsigned long long)cy.n_chk);
}

// Every length is checked before a field is read: feed the decoder damaged
// packets and require that it counts them and neither crashes nor reads wild.
static void test_malformed() {
  L2Engine eng(8, 12);
  uint8_t session[mold::kSession];
  mold::make_session(session, 1);
  // the buffer is exactly as long as the packet, so sanitizers catch any overread
  auto run = [&](std::vector<uint8_t> blocks, uint16_t count) {
    std::vector<uint8_t> pkt(mold::kHdr);
    mold::put_header(pkt.data(), session, 1, count);
    pkt.insert(pkt.end(), blocks.begin(), blocks.end());
    return process_packet(eng, pkt.data(), uint32_t(pkt.size()), 0);
  };
  uint8_t m[64];
  const size_t l = itch::enc_add(m, 1, 0, 5, true, 100, "TF000001", 1000000);
  std::vector<uint8_t> good{0, uint8_t(l)};
  good.insert(good.end(), m, m + l);

  CHECK(run(good, 1) == 1 && eng.live_orders() == 1);
  uint64_t bad = eng.stats().malformed;
  CHECK(run(good, 3) == 1);  // header claims 3 messages, the packet holds 1
  CHECK(eng.stats().malformed == bad + 1 && eng.stats().dup_add == 1);
  bad = eng.stats().malformed;
  std::vector<uint8_t> trunc(good.begin(), good.end() - 5);  // block length runs past the packet
  CHECK(run(trunc, 1) == 0 && eng.stats().malformed == bad + 1);
  bad = eng.stats().malformed;
  std::vector<uint8_t> shortmsg{0, 10, 'A', 0, 1, 0, 0, 0, 0, 0, 0, 0, 0};  // an 'A' only 10 bytes long
  CHECK(run(shortmsg, 1) == 1 && eng.stats().malformed == bad + 1);
  const uint64_t ign = eng.stats().ignored;
  CHECK(run({0, 0}, 1) == 1 && eng.stats().ignored == ign + 1);            // zero-length block
  CHECK(run({0, 3, 'S', 0, 0}, 1) == 1 && eng.stats().ignored == ign + 2);  // a type the book does not use
  CHECK(run({0}, 1) == 0);                                                  // not even a length
  uint8_t tiny[5] = {};
  CHECK(process_packet(eng, tiny, 5, 0) == 0);                              // shorter than a header

  // operations on references we never saw are counted and skipped
  const uint64_t unk = eng.stats().unknown_ref;
  std::vector<uint8_t> del{0, 19};
  del.resize(2 + itch::enc_delete(m, 1, 0, 999));
  std::memcpy(del.data() + 2, m, 19);
  CHECK(run(del, 1) == 1 && eng.stats().unknown_ref == unk + 1);
  // a reduction never takes an order or a level below zero
  std::vector<uint8_t> ex{0, 31};
  ex.resize(2 + itch::enc_exec(m, 1, 0, 5, 5000, 1));
  std::memcpy(ex.data() + 2, m, 31);
  CHECK(run(ex, 1) == 1 && eng.stats().overfill == 1 && eng.live_orders() == 0);
  size_t levels = 0;
  eng.for_each_level([&](uint32_t, uint32_t, uint32_t, uint32_t) { ++levels; });
  CHECK(levels == 0);
  std::printf("malformed input       ok\n");
}

// Backward-shift delete against std::unordered_map, on a table small enough
// that probe runs wrap past the end constantly.
static void test_order_map() {
  OrderMap map(8);  // 256 slots
  std::unordered_map<uint64_t, uint32_t> ref;
  Rng rng(7);
  std::vector<uint64_t> keys;
  uint64_t next = 1;
  for (int step = 0; step < 400'000; ++step) {
    const bool grow = ref.size() < 200 && (ref.size() < 40 || rng.below(100) < 52);
    if (grow) {
      const uint64_t k = next++;
      Order* o = map.insert(k);
      CHECK(o != nullptr);
      if (o) o->qty = uint32_t(k * 3);
      ref[k] = uint32_t(k * 3);
      keys.push_back(k);
    } else if (!keys.empty()) {
      const size_t i = rng.below(uint32_t(keys.size()));
      const uint64_t k = keys[i];
      keys[i] = keys.back();
      keys.pop_back();
      Order* o = map.find(k);
      CHECK(o != nullptr);
      if (o) map.erase(o);
      ref.erase(k);
    }
    if (step % 97 == 0) {
      for (uint64_t k : keys) {
        Order* o = map.find(k);
        if (!o || o->qty != ref[k]) { CHECK(!"live key lost or corrupted after erase"); return; }
      }
      CHECK(map.find(next + 1000) == nullptr);
      CHECK(map.size() == ref.size());
    }
  }
  CHECK(map.insert(keys.empty() ? 1 : keys[0]) == nullptr || keys.empty());  // duplicate insert is refused
  std::printf("order map             ok   400000 insert/erase steps at up to 78%% load match std::unordered_map\n");
}

int main() {
  test_round_trip();
  test_cycle();
  test_malformed();
  test_order_map();
  std::printf(g_fail ? "wire_test: %d FAILED\n" : "wire_test: all passed\n", g_fail);
  return g_fail ? 1 : 0;
}
