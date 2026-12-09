// Inputs for tools/verify_book.py, the independent Python book rebuild.
//
// Generates a cycle, applies the ramp and steady-state packets through the
// C++ engine (stopping before the drain, so the book is full), and writes:
//
//   <dir>/packets.bin   every packet applied: [length:2 little-endian][MoldUDP64 datagram]
//   <dir>/book.csv      the C++ book: one row per non-empty level, plus best bid and ask per symbol
//
//   dump_book <dir> [--msgs 1000000] [--live 50000] [--symbols 256] [--seed 42]
#include <cstdio>
#include <string>
#include "tf/args.hpp"
#include "tf/book.hpp"
#include "tf/gen.hpp"

using namespace tf;

int main(int argc, char** argv) {
  if (argc < 2) { std::fprintf(stderr, "usage: dump_book <dir> [--msgs N] [--live N] [--symbols N] [--seed N]\n"); return 2; }
  const std::string dir = argv[1];
  GenConfig gc;
  gc.steady_msgs = uint64_t(argi(argc, argv, "--msgs", 1'000'000));
  gc.target_live = uint32_t(argi(argc, argv, "--live", 50'000));
  gc.symbols = uint32_t(argi(argc, argv, "--symbols", 256));
  gc.seed = uint64_t(argi(argc, argv, "--seed", 42));
  const Cycle cy = generate(gc);

  unsigned log2 = 12;
  while ((uint64_t(1) << log2) < uint64_t(cy.peak_live) * 4) ++log2;
  L2Engine eng(gc.symbols, log2);

  FILE* fp = std::fopen((dir + "/packets.bin").c_str(), "wb");
  if (!fp) { perror("packets.bin"); return 1; }
  uint8_t session[mold::kSession], pkt[1500];
  mold::make_session(session, 1);
  uint64_t seq = 1, msgs = 0;
  for (size_t i = 0; i < cy.steady_end; ++i) {
    const size_t len = cy.datagram(i, session, seq, pkt);
    const uint16_t l16 = uint16_t(len);
    std::fwrite(&l16, 2, 1, fp);
    std::fwrite(pkt, 1, len, fp);
    msgs += process_packet(eng, pkt, uint32_t(len), 0);
    seq += cy.pkts[i].count;
  }
  std::fclose(fp);

  FILE* fb = std::fopen((dir + "/book.csv").c_str(), "w");
  if (!fb) { perror("book.csv"); return 1; }
  std::fprintf(fb, "locate,side,price,qty\n");
  size_t levels = 0;
  eng.for_each_level([&](uint32_t loc, uint32_t side, uint32_t price, uint32_t qty) {
    std::fprintf(fb, "%u,%c,%u,%u\n", loc, side ? 'S' : 'B', price, qty);
    ++levels;
  });
  for (uint32_t s = 0; s < gc.symbols; ++s) {
    std::fprintf(fb, "%u,BEST_BID,%u,0\n", s, eng.best_bid(s));
    std::fprintf(fb, "%u,BEST_ASK,%u,0\n", s, eng.best_ask(s));
  }
  std::fclose(fb);

  const EngineStats& st = eng.stats();
  std::printf("dump_book: %llu messages in %zu packets -> %zu live orders, %zu price levels; checksums ok %llu bad %llu, "
              "unknown_ref %llu, out_of_window %llu\n",
              (unsigned long long)msgs, cy.steady_end, eng.live_orders(), levels, (unsigned long long)st.chk_ok,
              (unsigned long long)st.chk_bad, (unsigned long long)st.unknown_ref, (unsigned long long)st.out_of_window);
  return st.chk_bad == 0 ? 0 : 1;
}
