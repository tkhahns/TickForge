# TickForge

A market-data feed handler in C++20 on plain kernel sockets, built from the TickForge Build Guide. It receives MoldUDP64 / ITCH 5.0 over UDP multicast with `recvmmsg` straight into the slots of a lock-free SPSC ring, sequences and decodes each message in place, maintains an L2 book per symbol, detects and repairs sequence gaps, and writes ticks to a memory-mapped column store that exports to Parquet for analysis in Python. A feed simulator, a SoupBinTCP order-entry session layer, a fault-injection harness and strace / tcpdump diagnostics come with it.

It was written against the guide with the guide's reference bundle open alongside, as the guide suggests. The overall structure and several utilities (argument parsing, the huge-page allocator, the histogram, the column store, the Parquet export) follow that bundle closely. The parts the bundle leaves out are new: a price-time matching book in the generator, send timestamps (`--stamp` / `--e2e`), the TCP snapshot service and resync, publisher book checksums verified by the handler at full speed, and the clock and spin-loop handling for virtual machines. Neither the guide nor the bundle is part of this repository.

## Measured results

Measured on 11 Nov 2026 on a laptop: Core Ultra 7 155U (2 fast cores, 8 efficiency cores, 2 low-power cores), Windows 11, simulator and handler in one WSL 2 guest (kernel 6.18, g++ 13.3, `-O3 -march=native`), loopback multicast. The guest's clock was checked against the host's before and after. Full tables, parameters and environment are in [results/SUMMARY.md](results/SUMMARY.md), generated from the raw run output by `tools/summarize_results.py`.

| Target | Measured |
| --- | --- |
| 10M+ msg/s over UDP multicast | **14M msg/s** held for 20 s with 0 sequence gaps, 0 kernel drops and 0 book-checksum mismatches, in 3 of 3 sweeps in each two-thread mode (280M messages per step). 10M and 12M passed 9 of 9 sweeps across all three handler modes. First fail: 16M with two threads, 14M with one |
| Under 1 µs L2 decode | Full path per message at 10M msg/s: **71.6–73.1 ns** with one thread, 82.3–86.0 ns with two threads and a blocking reader, 88.3–90.5 ns with a spinning reader. Sampled per-message decode and apply: p50 28 ns, p99 299 ns, p99.9 443 ns, p99.99 18.9 µs |
| Lock-free SPSC rings | Two-thread packet ring, saturated, no sockets: 17.3–18.3M msg/s with every message delivered in order. ThreadSanitizer: 0 reports |
| Parquet tick exports analysed in Python | 27,055,303 ticks captured at 10M msg/s with none dropped; 541.1 MB of columns → 168.6 MB Parquet; read-back checksums match on all six columns. DuckDB and pandas checks: 0 of 20,541,521 quote changes crossed, 0 of 6,513,782 trades away from the touch |
| Gap detection and recovery across 5 outage scenarios | **MTTD 0.39 s, MTTR 1.20 s** with a 3.3 s feed stall and a 2.5 s gateway hang; 0.39 s and 0.74 s with the build guide's 2.0 s and 1.5 s. 328 trials, none undetected |
| Debugged via strace and tcpdump | Four sessions with output, each ending in a code change: [docs/DIAGNOSTICS.md](docs/DIAGNOSTICS.md) |

What these figures are not:

- **Not a real wire.** Simulator and handler share one host over loopback. Step 9 of the build guide, two hosts on a 10 GbE link, is not done.
- **Not latency.** Cost per message is a service time; a 1,400-byte datagram carries about 45 messages, and latency under load is mostly queueing. Kernel receive stamp to book update, with single-packet sends, had a median of 4.2–4.8 µs from 1M to 10M msg/s, but a p99 of 0.6–1.2 ms at 10M, and a median of 31–38 µs with 32-packet bursts.
- **Not zero copies end to end.** `recvmmsg` copies each datagram once, into a ring slot. "Zero-copy decode" means nothing copies it again.
- **Not uniform fault handling.** Sequence faults are caught on the next packet. Silent faults are caught when a timer expires, and those set the means.
- **Not a property of the system alone, for MTTR.** It is set by how long the scripted outages last; the parameters are recorded with the result.
- **Not a server.** On this laptop the result depends on host configuration found during the build: see "Running in a virtual machine" below.

## How it fits together

```
 feed_sim (the "exchange")                         feed_handler
 ─────────────────────────                         ────────────────────────────────────────────────────────────
 cycle generated offline                            reader thread            processor thread         writer thread
 (price-time book, never crosses)                   ─────────────            ────────────────         ─────────────
        │                                           epoll + recvmmsg         sequencer                TickStore
        ▼                                           into ring slots  ──────▶ decode in place  ──────▶ mmap columns
 sendmmsg ── UDP multicast 239.1.1.1:30001 ───────▶ (slots ARE the           L2 book per symbol       ts.u64 price.u32 ...
        ▲                                            receive buffers)        gap recovery                  │
        │                                                 ▲   SPSC packet ring      │   SPSC tick queue    ▼
 re-request server  ◀── unicast UDP :30002 ───────────────┴─────────────────────────┘                 export_parquet.py
 snapshot server    ◀── TCP :30003 (resync when re-requests give up, or on a late join)               analyze_ticks.py
```

- **Zero-copy decode.** `recvmmsg` copies each datagram once, from the socket buffer into a ring slot. Nothing copies it again: the sequencer and the book read fields in place with `memcpy` + byte swap.
- **Two SPSC rings.** Reader → processor carries packets (65,536 slots of 2 KiB, huge-page backed). Processor → writer carries ticks by value. Each cursor has one writer, each side caches the other's cursor, and both publish in batches.
- **Flat, pre-sized state.** The order map is open addressing with backward-shift delete over 16-byte entries; the price ladder is 4,096 aggregate quantities per symbol and side, indexed by tick. No allocation and no page fault after start-up.
- **One sequencer entry point.** Live packets and unicast retransmissions take the same path, and the sequence number alone decides: deliver, drop as duplicate, deliver the unseen part, or open a gap and stash.
- **Book checksums in the stream.** The simulator states one symbol's book checksum every 4,096 messages. The handler recomputes it from its own ladder, so a run proves at full speed that the book is right, not only that no packet was lost.

## Build and run

Linux only (`recvmmsg`, `epoll`, `SO_RCVBUFFORCE`). On Windows it runs under WSL 2.

```bash
tools/bootstrap.sh          # once: g++, strace, tcpdump, Python venv with pyarrow / duckdb / pandas
make -j && make test        # build, then every self-checking gate
sudo ./run_all.sh           # throughput steps, fault harness, tick export + analysis, diagnostics -> results/
```

Individual pieces:

| Command | What it does |
| --- | --- |
| `make test` | Wire round-trip, generator invariants, order-map property test, seven sequencer cases, gateway kill + freeze, tick-store read-back, saturated ring, Python book rebuild, decode benchmark |
| `tools/run_pair.sh "<handler args>" "<sim args>" [dir]` | Simulator against handler on one host over loopback multicast |
| `tools/run_throughput.sh` | Rate steps of 20 s; a step passes with 0 gaps, 0 `RcvbufErrors`, 0 socket drops, 0 checksum mismatches |
| `tools/run_latency.sh` | Wire-to-book and send-to-book latency with single-packet sends |
| `tools/run_bench.sh` | Decode cost against live-order count, huge pages and prefetch; saturated two-thread ring |
| `tools/run_faults.sh` | Five outage scenarios, 20 trials, time to detect and time to recover |
| `tools/run_ticks.sh` | Tick capture → Parquet → DuckDB / pandas analysis with consistency checks |
| `sudo tools/diag_tcpdump.sh` | Is a gap on the wire or only in the handler? |
| `sudo tools/diag_strace.sh` | How long each receive call takes; is any other syscall on the hot path? |
| `make tsan` / `make asan` | ThreadSanitizer and AddressSanitizer + UBSan builds |

## Layout

```
include/tf/   wire.hpp       MoldUDP64 + ITCH layouts, in-place field readers, encoders
              spsc.hpp       PacketRing (slots are the receive buffers), SpscQueue<T>
              order_map.hpp  open addressing, backward-shift delete
              book.hpp       price ladder, L2 engine, two-pass packet processing
              sequencer.hpp  gap detection, stash, re-request timers
              soup.hpp       SoupBinTCP framer, client state machine, test server
              tick_store.hpp mmap column store, reader
              gen.hpp        offline order-flow generator with a price-time book
src/          feed_sim  feed_handler  bench_decode  bench_ring  seq_test  gateway_test
              tick_store_test  dump_book  wire_test
tools/        bootstrap.sh                   compiler, diagnostics tools, Python venv
              run_*.sh                       measurement harnesses (pair, throughput, latency, bench, faults, ticks)
              diag_tcpdump.sh  diag_strace.sh  the two diagnostic sessions
              fault_report.py  throughput_table.py  summarize_results.py   reports from raw output
              export_parquet.py  analyze_ticks.py  verify_book.py          Python research layer
              pcap_seqcheck.py  strace_summary.py                          capture and trace readers
              check_clock.py  wsl_clock_check.ps1                          clock checks (guest, Windows host)
run_all.sh    one command: build, self-checks, every harness, summary
results/      raw output of the runs behind every number in this file
docs/         DIAGNOSTICS.md: the strace, tcpdump, clock and hypervisor sessions, with output
```

## What the four numbers mean

| Number | Definition | How it is measured |
| --- | --- | --- |
| Messages per second | Messages the handler sequences, decodes and applies per second, held for 20 s with zero sequence gaps and zero kernel drops | The handler counts applied messages between the first and last data packet of the measured window. A step passes only with 0 gaps, 0 `RcvbufErrors`, 0 socket drops and 0 book-checksum mismatches, with the sender on schedule |
| Cost per message | Sequence check, in-place decode and book update, plus that message's share of the `recvmmsg` call | TSC around every packet and around every `recvmmsg`, divided by messages applied; percentiles from TSC samples around individual messages |
| MTTD | Mean over the five scenarios of (handler logs detection − harness injects fault) | Joined event logs from injector and handler on one clock |
| MTTR | Mean of (back in sequence, or session re-established − fault injected). It includes detection | Same logs |

## Fault scenarios

| Scenario | Injected | Detected by | Detection is bounded by | Recovery is bounded by |
| --- | --- | --- | --- | --- |
| Packet loss | 1 packet in 2,000 dropped at the source | Next packet's sequence number | Packet spacing | 500 µs reorder wait plus one re-request round trip |
| Reordering | Adjacent packets swapped | Sequence number | Packet spacing | Closes inside the reorder wait, no request sent |
| Feed stall | Publisher silent | No data or heartbeat for 750 ms | The silence timeout | How long the publisher stays silent |
| Publisher restart | Down, then a new session with sequence numbers back at 1 | Session id on the first new packet | How long it is down | A few milliseconds to clear the book |
| Gateway hang | Order-entry server frozen, socket left open | 1 s heartbeat timeout | The heartbeat timeout | How long the server stays frozen |

MTTD is set by the two timeouts. MTTR is set by the outage lengths in the script, because with one feed line and one gateway the handler can only recover when the far side comes back. The outage lengths, both timeouts and the trial counts are recorded next to every result in `results/faults*/params.json`; without them the means cannot be reproduced. `tools/run_faults.sh` defaults to a 3.3 s stall and a 2.5 s hang; `PRESET=reference` uses the build guide's 2.0 s and 1.5 s.

## Running in a virtual machine, WSL 2 included

Two things silently distort measurements in a VM. Both were found the hard way and are described in [docs/DIAGNOSTICS.md](docs/DIAGNOSTICS.md).

- **The clock.** Every interval is measured on `CLOCK_MONOTONIC_RAW`. Run `tools/check_clock.py` before trusting any timing; under WSL also run `tools\wsl_clock_check.ps1` on the Windows side. A fresh Ubuntu WSL distro runs `systemd-timesyncd` alongside WSL's own host sync, and the two fight: disable one (`systemctl disable --now systemd-timesyncd`).
- **Spin loops.** Under a hypervisor the busy-wait loops spin without `pause`, because tight `pause` loops cause pause-loop VM exits. `TF_SPIN=pause|plain` overrides the automatic choice.

On a host with fewer fast cores than busy threads, run the handler with `--inline` (one thread) or `--spin 0` (the reader blocks in `epoll_wait` instead of spinning).

## Build-guide steps

| # | Step | State |
| --- | --- | --- |
| 1 | Wire format and offline generator | Done: `wire_test` |
| 2 | Order map, price ladder, `bench_decode` | Done: `bench_decode`, `dump_book` + `tools/verify_book.py` |
| 3 | Simulator and single-thread handler over loopback | Done: `feed_sim`, `feed_handler --inline` |
| 4 | SPSC packet ring; reader and processor threads | Done: `bench_ring`, ThreadSanitizer clean |
| 5 | Sequencer and re-request | Done: `seq_test` (seven cases plus two edge cases); snapshot resync added |
| 6 | Order-entry session layer | Done: `gateway_test` |
| 7 | Fault harness, event log, report | Done: `tools/run_faults.sh`, `tools/fault_report.py` |
| 8 | Tick store and Parquet export | Done: `tick_store_test`, `tools/run_ticks.sh` |
| 9 | Two-host run on a real wire | Not done: needs a second machine. Every run here is loopback multicast on one host and must be reported as such |
| 10 | Docker, Terraform, dashboard, runbooks | Partly: `tools/bootstrap.sh` then `./run_all.sh` take a fresh copy of the tree to a full passing run (checked with `QUICK=1`, in a distro that already had the apt packages); `Dockerfile` is written but was not built here (no Docker on this machine); no Terraform or dashboard |
