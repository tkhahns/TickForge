// Step 2 gate: what one message costs to decode and apply, on one thread, with
// no sockets. Mean over the steady-state phase, plus a per-message histogram
// taken by reading the TSC before and after sampled messages.
//
//   bench_decode [--live 500000] [--msgs 16000000] [--symbols 256] [--passes 3]
//                [--orders-log2 N] [--no-prefetch] [--cpu N] [--json FILE]
//   TF_NO_THP=1 bench_decode ...     the same without transparent huge pages
//
// Gate: mean under 100 ns per message, p99.9 under 1 microsecond.
#include <cstdio>
#include <vector>
#include "tf/args.hpp"
#include "tf/book.hpp"
#include "tf/clock.hpp"
#include "tf/gen.hpp"
#include "tf/hist.hpp"

using namespace tf;

int main(int argc, char** argv) {
  GenConfig gc;
  gc.target_live = uint32_t(argi(argc, argv, "--live", 500'000));
  gc.steady_msgs = uint64_t(argi(argc, argv, "--msgs", 16'000'000));
  gc.symbols = uint32_t(argi(argc, argv, "--symbols", 256));
  const int passes = int(argi(argc, argv, "--passes", 3));
  const bool no_prefetch = flag(argc, argv, "--no-prefetch");
  const char* json_path = arg(argc, argv, "--json", nullptr);
  pin_to_cpu(int(argi(argc, argv, "--cpu", -1)));

  const Cycle cy = generate(gc);
  print_cycle(cy);

  // Size the order map at about four times the peak live-order count.
  unsigned log2 = 12;
  while ((uint64_t(1) << log2) < uint64_t(cy.peak_live) * 4) ++log2;
  log2 = unsigned(argi(argc, argv, "--orders-log2", log2));
  L2Engine eng(gc.symbols, log2);
  eng.set_prefetch(!no_prefetch);
  const TscClock clk;
  std::printf("order map: %zu slots (%zu MiB) for %u peak live orders = %.0f%% load; prefetch %s; huge pages %s\n",
              eng.order_slots(), eng.order_slots() * sizeof(Order) >> 20, cy.peak_live,
              100.0 * cy.peak_live / double(eng.order_slots()), no_prefetch ? "off" : "on",
              std::getenv("TF_NO_THP") ? "off" : "requested");

  // Pre-build the datagrams once so the timed loop reads them the way the
  // handler reads ring slots: header in front, blocks behind, decoded in place.
  struct Dgram { uint32_t off, len; };
  std::vector<uint8_t> wire;
  std::vector<Dgram> dg(cy.pkts.size());
  wire.resize(cy.blocks.size() + cy.pkts.size() * mold::kHdr);
  uint8_t session[mold::kSession];
  mold::make_session(session, 1);
  {
    size_t off = 0;
    uint64_t seq = 1;
    for (size_t i = 0; i < cy.pkts.size(); ++i) {
      const size_t len = cy.datagram(i, session, seq, wire.data() + off);
      dg[i] = Dgram{uint32_t(off), uint32_t(len)};
      off += len;
      seq += cy.pkts[i].count;
    }
  }
  if (wire.size() >= (uint64_t(4) << 30)) { std::fprintf(stderr, "cycle too large for 32-bit offsets\n"); return 1; }

  Hist h_msg, h_pkt;
  double best_ns = 1e30, worst_ns = 0, sum_ns = 0;
  uint64_t timer_ticks = ~0ull;
  for (int i = 0; i < 10000; ++i) {
    const uint64_t c0 = rdtsc(), c1 = rdtsc();
    if (c1 - c0 < timer_ticks) timer_ticks = c1 - c0;
  }

  for (int pass = 0; pass <= passes; ++pass) {  // pass 0 warms caches and page tables and is discarded
    uint64_t steady_ticks = 0, steady_msgs = 0;
    for (size_t i = 0; i < cy.pkts.size(); ++i) {
      const uint8_t* pkt = wire.data() + dg[i].off;
      const bool steady = i >= cy.steady_begin && i < cy.steady_end;
      if (steady && pass > 0 && i % 61 == 0) {
        // Sampled packet: time every message on its own. Kept out of the mean.
        process_blocks(eng, pkt + mold::kHdr, pkt + dg[i].len, mold::msgs(pkt), 0, [&](const uint8_t* m) noexcept {
          const uint64_t c0 = rdtsc();
          eng.on_message(m);
          h_msg.add(clk.to_ns(rdtsc() - c0));
        });
        continue;
      }
      const uint64_t c0 = rdtsc();
      const uint32_t n = process_packet(eng, pkt, dg[i].len, 0);
      const uint64_t c1 = rdtsc();
      if (steady) {
        steady_ticks += c1 - c0;
        steady_msgs += n;
        if (pass > 0 && i % 7 == 0) h_pkt.add(clk.to_ns(c1 - c0) / n);
      }
    }
    if (eng.live_orders() != 0 || eng.stats().chk_bad != 0) {
      std::fprintf(stderr, "FAIL: book not empty at end of cycle (%zu live) or checksum mismatch (%llu)\n", eng.live_orders(),
                   (unsigned long long)eng.stats().chk_bad);
      return 1;
    }
    const double ns = clk.to_ns_f(steady_ticks) / double(steady_msgs);
    if (pass == 0) {
      std::printf("warm-up pass      %6.1f ns/msg (discarded)\n", ns);
      continue;
    }
    std::printf("pass %d            %6.1f ns/msg = %5.2f M msg/s on one core  (%llu steady-state msgs)\n", pass, ns, 1e3 / ns,
                (unsigned long long)steady_msgs);
    best_ns = ns < best_ns ? ns : best_ns;
    worst_ns = ns > worst_ns ? ns : worst_ns;
    sum_ns += ns;
  }
  const double mean_ns = sum_ns / passes;
  const EngineStats& st = eng.stats();
  std::printf("decode + apply    mean %.1f ns/msg over %d passes (best %.1f, worst %.1f)\n", mean_ns, passes, best_ns, worst_ns);
  std::printf("per-message samples include %.1f ns of timer overhead (two TSC reads)\n", clk.to_ns_f(timer_ticks));
  h_msg.print("decode+apply per message", "ns");
  h_pkt.print("decode+apply per msg, packet mean", "ns");
  std::printf("book checks       checksums ok %llu bad %llu, unknown_ref %llu, out_of_window %llu, malformed %llu\n",
              (unsigned long long)st.chk_ok, (unsigned long long)st.chk_bad, (unsigned long long)st.unknown_ref,
              (unsigned long long)st.out_of_window, (unsigned long long)st.malformed);
  const bool pass_gate = mean_ns < 100.0 && h_msg.pct(99.9) < 1000;
  std::printf("GATE %s: mean %.1f ns (< 100), p99.9 %llu ns (< 1000)\n", pass_gate ? "PASS" : "FAIL", mean_ns,
              (unsigned long long)h_msg.pct(99.9));
  if (json_path) {
    if (FILE* f = std::fopen(json_path, "w")) {
      std::fprintf(f,
                   "{\"live\":%u,\"order_slots\":%zu,\"order_map_mib\":%zu,\"prefetch\":%s,\"thp\":%s,\"mean_ns\":%.2f,"
                   "\"best_ns\":%.2f,\"worst_ns\":%.2f,\"timer_overhead_ns\":%.2f,\"msg_ns\":%s,\"pkt_ns_per_msg\":%s,\"pass\":%s}\n",
                   cy.peak_live, eng.order_slots(), eng.order_slots() * sizeof(Order) >> 20, no_prefetch ? "false" : "true",
                   std::getenv("TF_NO_THP") ? "false" : "true", mean_ns, best_ns, worst_ns, clk.to_ns_f(timer_ticks),
                   h_msg.json().c_str(), h_pkt.json().c_str(), pass_gate ? "true" : "false");
      std::fclose(f);
    }
  }
  return pass_gate ? 0 : 1;
}
