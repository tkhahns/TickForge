// Step 8 gate (C++ half): write ticks through the mmap column store, read them
// back through a fresh mapping, and require the checksums to match.
//
//   tick_store_test <dir> [--rows 3000000]
#include <cstdio>
#include <string>
#include "tf/args.hpp"
#include "tf/clock.hpp"
#include "tf/gen.hpp"
#include "tf/tick_store.hpp"

using namespace tf;

static Tick make_tick(Rng& rng, uint64_t& ts) {
  static const uint8_t types[] = {'A', 'A', 'A', 'D', 'D', 'U', 'E', 'X', 'T', 'Q'};
  ts += 50 + rng.below(300);
  return Tick{ts, 1'000'000 + rng.below(20'000) * 100, 100 * (1 + rng.below(10)), uint16_t(rng.below(256)),
              types[rng.below(sizeof types)], uint8_t(rng.below(2) ? 'B' : 'S')};
}

int main(int argc, char** argv) {
  if (argc < 2) { std::fprintf(stderr, "usage: tick_store_test <dir> [--rows N]\n"); return 2; }
  const std::string dir = argv[1];
  const uint64_t rows = uint64_t(argi(argc, argv, "--rows", 3'000'000));

  TickSum wrote;
  uint64_t write_ns = 0, mid_rows = 0;
  bool mid_ok = true;
  {
    TickStore store(dir);
    Rng rng(99);
    uint64_t ts = 34'200ull * 1'000'000'000ull;
    const uint64_t t0 = now_ns();
    for (uint64_t i = 0; i < rows; ++i) {
      const Tick t = make_tick(rng, ts);
      wrote.add(t);
      store.append(t);
      if ((i & 0xFFFF) == 0xFFFF) store.commit();
      if (i == rows / 2) {
        // A reader may open the store while the writer is still appending: it
        // sees exactly the committed rows and they already hold their values.
        store.commit();
        write_ns += now_ns() - t0;
        TickReader mid(dir);
        mid_rows = mid.rows();
        Rng r2(99);
        uint64_t ts2 = 34'200ull * 1'000'000'000ull;
        for (uint64_t k = 0; k < mid_rows; ++k) {
          const Tick want = make_tick(r2, ts2), got = mid.at(k);
          if (got.ts != want.ts || got.price != want.price || got.qty != want.qty || got.locate != want.locate ||
              got.type != want.type || got.side != want.side) { mid_ok = false; break; }
        }
        write_ns -= now_ns() - t0;  // leave the read-back out of the write timing
      }
    }
    write_ns += now_ns() - t0;
    store.close();
  }

  TickReader rd(dir);
  TickSum read;
  for (uint64_t i = 0; i < rd.rows(); ++i) read.add(rd.at(i));

  const double ns_row = double(write_ns) / double(rows);
  const double row_bytes = 8 + 2 + 1 + 1 + 4 + 4;
  const bool ok = rd.rows() == rows && read.h == wrote.h && mid_ok && mid_rows == rows / 2 + 1;
  std::printf("tick store: appended %llu rows at %.1f ns/row (%.0f MB/s into the page cache, %.0f-byte rows)\n",
              (unsigned long long)rows, ns_row, row_bytes * 1e3 / ns_row, row_bytes);
  std::printf("            mid-write reader saw %llu committed rows, contents %s\n", (unsigned long long)mid_rows,
              mid_ok ? "correct" : "WRONG");
  std::printf("            read back %llu rows, checksum %016llx vs written %016llx\n", (unsigned long long)rd.rows(),
              (unsigned long long)read.h, (unsigned long long)wrote.h);
  std::printf("tick_store_test: %s\n", ok ? "passed (read-back checksums match)" : "FAILED");
  return ok ? 0 : 1;
}
