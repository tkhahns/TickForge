// Step 4 gate: the SPSC packet ring under saturation, two threads, no sockets.
//
// A producer thread stands in for the reader: it copies pre-built datagrams
// into ring slots in batches, exactly as recvmmsg would fill them, and never
// waits for anything except a full ring. A consumer thread decodes each slot
// in place and applies it to the book.
//
// Every message must be delivered: the consumer checks that sequence numbers
// are contiguous, that every book checksum in the stream matches, and that the
// book is empty when the producer stops at the end of a cycle.
// Build with -fsanitize=thread (make tsan) to check the hand-off itself.
//
//   bench_ring [--live 500000] [--msgs 16000000] [--secs 5] [--batch 32] [--rate R]
//              [--cpu-prod N] [--cpu-cons N] [--ring-log2 16] [--json FILE]
//
//   --rate R   pace the producer at R messages per second instead of saturating.
//              Saturated, the consumer is a full ring behind and reads slots the
//              producer wrote long ago. Paced below its capacity it keeps up and
//              reads each slot straight out of the producer core's cache, which
//              is what the live handler's processor does at normal load.
#include <atomic>
#include <cstdio>
#include <thread>
#include "tf/args.hpp"
#include "tf/book.hpp"
#include "tf/clock.hpp"
#include "tf/gen.hpp"
#include "tf/spsc.hpp"

using namespace tf;

int main(int argc, char** argv) {
  GenConfig gc;
  gc.target_live = uint32_t(argi(argc, argv, "--live", 500'000));
  gc.steady_msgs = uint64_t(argi(argc, argv, "--msgs", 16'000'000));
  gc.symbols = uint32_t(argi(argc, argv, "--symbols", 256));
  const double secs = argf(argc, argv, "--secs", 5);
  const unsigned batch = unsigned(argi(argc, argv, "--batch", 32));
  const double pace = argf(argc, argv, "--rate", 0);
  const int cpu_prod = int(argi(argc, argv, "--cpu-prod", -1)), cpu_cons = int(argi(argc, argv, "--cpu-cons", -1));
  const char* json_path = arg(argc, argv, "--json", nullptr);

  const Cycle cy = generate(gc);
  print_cycle(cy);
  unsigned log2 = 12;
  while ((uint64_t(1) << log2) < uint64_t(cy.peak_live) * 4) ++log2;

  PacketRing ring(unsigned(argi(argc, argv, "--ring-log2", 16)));
  L2Engine eng(gc.symbols, log2);
  std::atomic<bool> done{false};
  std::atomic<uint64_t> produced_msgs{0}, produced_pkts{0}, full_spins{0};
  uint64_t consumed_msgs = 0, consumed_pkts = 0, seq_errors = 0, cons_ns = 0, decode_ticks = 0;
  const TscClock clk;

  std::thread prod([&] {
    name_thread("tf-producer");
    pin_to_cpu(cpu_prod);
    RingWriter w(ring);
    uint8_t session[mold::kSession];
    mold::make_session(session, 1);
    uint64_t seq = 1, msgs = 0, pkts = 0, spins = 0;
    size_t idx = 0;
    const uint64_t t_begin = now_ns(), t_end = t_begin + uint64_t(secs * 1e9);
    bool stop = false;
    while (!stop) {
      if (pace > 0) {  // absolute schedule on message count, spinning: same pacing as the simulator
        const uint64_t due = t_begin + uint64_t(double(msgs) * 1e9 / pace);
        while (now_ns() < due) spin_wait();
      }
      const unsigned n = w.reserve(batch);
      if (n == 0) { ++spins; spin_wait(); continue; }  // ring full: the consumer is the bottleneck, which is the point
      unsigned filled = 0;
      for (; filled < n; ++filled) {
        Slot& s = w.slot(filled);
        s.len = uint32_t(cy.datagram(idx, session, seq, s.data));  // the one copy, straight into the slot
        s.rx_tsc = 0;
        s.rx_wall_ns = 0;
        s.src = 0;
        seq += cy.pkts[idx].count;
        msgs += cy.pkts[idx].count;
        ++pkts;
        if (++idx == cy.pkts.size()) {
          idx = 0;
          if (now_ns() >= t_end) { stop = true; ++filled; break; }  // stop only at a cycle boundary: book must be empty
        }
      }
      w.commit(filled);  // one release-store per batch
    }
    produced_msgs.store(msgs);
    produced_pkts.store(pkts);
    full_spins.store(spins);
    done.store(true, std::memory_order_release);
  });

  std::thread cons([&] {
    name_thread("tf-consumer");
    pin_to_cpu(cpu_cons);
    RingReader r(ring);
    uint64_t expected = 1;
    const uint64_t t0 = now_ns();
    for (;;) {
      const unsigned n = r.available(64);
      if (n == 0) {
        if (done.load(std::memory_order_acquire) && r.drained()) break;
        spin_wait();
        continue;
      }
      for (unsigned i = 0; i < n; ++i) {
        const Slot& s = r.slot(i);
        if (mold::seq(s.data) != expected) ++seq_errors;
        const uint64_t c0 = rdtsc();
        const uint32_t c = process_packet(eng, s.data, s.len, 0);
        decode_ticks += rdtsc() - c0;
        expected = mold::seq(s.data) + c;
        consumed_msgs += c;
      }
      consumed_pkts += n;
      r.release(n);  // at most 64 packets between release-stores
    }
    cons_ns = now_ns() - t0;
  });

  prod.join();
  cons.join();

  const EngineStats& st = eng.stats();
  const double rate = double(consumed_msgs) / (double(cons_ns) / 1e9);
  const bool ok = consumed_msgs == produced_msgs.load() && consumed_pkts == produced_pkts.load() && seq_errors == 0 &&
                  st.chk_bad == 0 && st.unknown_ref == 0 && st.malformed == 0 && eng.live_orders() == 0;
  std::printf("produced %llu msgs in %llu packets; consumed %llu msgs in %llu packets over %.2f s\n",
              (unsigned long long)produced_msgs.load(), (unsigned long long)produced_pkts.load(),
              (unsigned long long)consumed_msgs, (unsigned long long)consumed_pkts, double(cons_ns) / 1e9);
  std::printf("two-thread ring, %s: %.2f M msg/s; consumer decode + apply %.1f ns/msg  (%.0f k pkt/s, ring full %llu times)\n",
              pace > 0 ? "paced" : "saturated", rate / 1e6, clk.to_ns_f(decode_ticks) / double(consumed_msgs),
              double(consumed_pkts) / (double(cons_ns) / 1e9) / 1e3, (unsigned long long)full_spins.load());
  std::printf("checks: sequence errors %llu, checksums ok %llu bad %llu, unknown_ref %llu, malformed %llu, live orders at end %zu\n",
              (unsigned long long)seq_errors, (unsigned long long)st.chk_ok, (unsigned long long)st.chk_bad,
              (unsigned long long)st.unknown_ref, (unsigned long long)st.malformed, eng.live_orders());
  std::printf("GATE %s: every message delivered, in order, book consistent\n", ok ? "PASS" : "FAIL");
  if (json_path) {
    if (FILE* f = std::fopen(json_path, "w")) {
      std::fprintf(f, "{\"msgs\":%llu,\"packets\":%llu,\"secs\":%.3f,\"rate\":%.0f,\"paced\":%s,\"decode_ns\":%.2f,\"ring_full\":%llu,"
                   "\"chk_ok\":%llu,\"pass\":%s}\n",
                   (unsigned long long)consumed_msgs, (unsigned long long)consumed_pkts, double(cons_ns) / 1e9, rate,
                   pace > 0 ? "true" : "false", clk.to_ns_f(decode_ticks) / double(consumed_msgs),
                   (unsigned long long)full_spins.load(), (unsigned long long)st.chk_ok, ok ? "true" : "false");
      std::fclose(f);
    }
  }
  return ok ? 0 : 1;
}
