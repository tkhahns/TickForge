# Diagnostics: what strace, tcpdump and the host's counters found

Each section is a session that was actually run while building TickForge on 11 Nov 2026 (WSL 2 on a Core Ultra 7 155U laptop, kernel 6.18, loopback multicast). Each one ended in a code or configuration change. The scripts reproduce the first two sessions; their raw output is under `results/diag/`.

| # | Symptom | Tool | Finding | Change |
| --- | --- | --- | --- | --- |
| 1 | Handler reports gaps | `tcpdump` | The capture tells wire loss from a slow reader, which look identical to the handler | Large gaps now resync from a snapshot |
| 2 | Is the hot path clean? | `strace` | The processor thread polled a socket with `recvfrom` while a gap was open | Replies are received by the reader thread |
| 3 | 1–2 fault trials in 20 came out 1.2 s late | event logs, `adjtimex`, host clock | Two time-sync agents fought; `CLOCK_MONOTONIC` ran up to 8% slow | Everything is timed on `CLOCK_MONOTONIC_RAW` |
| 4 | Same step passes, then fails minutes later | host per-core counters | `pause` in spin loops caused pause-loop VM exits; 2 busy guest threads cost 4.9 host cores | Spin loops skip `pause` under a hypervisor |

## 1. tcpdump: is the gap on the wire, or only in the handler?

`sudo tools/diag_tcpdump.sh` captures the feed port, the re-request port and the snapshot port while two different faults produce the same symptom:

```
tcpdump -i lo -n -s 96 -B 131072 -w capture.pcap "(udp and (port 30001 or port 30002)) or tcp port 30003"
```

`-s 96` keeps the link, IP and UDP headers plus the 20-byte MoldUDP64 header and nothing else. `tools/pcap_seqcheck.py` then walks the sequence numbers in the capture and compares them with the handler's own counters.

**A. One packet in 2,000 dropped at the source.**

```
capture: 179,904 feed datagrams to port 30001 carrying 7,996,955 messages over 5.09 s
wire:    89 sequence gaps (3,926 messages missing)
recover: 89 re-requests to port 30002 asking for 3,926 messages, 89 replies carrying 3,926 messages; 0 snapshot connections
handler: 89 gaps (3,926 messages), 89 re-requests, RcvbufErrors 0, applied 8,000,881 messages, book checksums 2,682 ok / 0 bad
verdict: ON THE WIRE
   18:36:16.274640 IP 127.0.0.1.52943 > 127.0.0.1.30002: UDP, length 20       <- re-request
   18:36:16.274735 IP 127.0.0.1.30002 > 127.0.0.1.52943: UDP, length 1398     <- reply, 95 us later
```

The capture has the same 89 holes the handler saw, so the packets never reached this host's stack. Look upstream, not at the handler.

**B. Nothing dropped at the source; the handler frozen with SIGSTOP for 150 ms behind a 1 MiB socket buffer.**

```
capture: 224,889 feed datagrams to port 30001 carrying 10,000,829 messages over 6.08 s
wire:    0 sequence gaps
recover: 0 re-requests, 0 replies; 1 snapshot connection to TCP port 30003
handler: 1 gaps (263,863 messages), 1 snapshots loaded, RcvbufErrors 5938, book checksums 3,345 ok / 0 bad
verdict: ONLY IN THE HANDLER
```

Every sequence number is in the capture, yet the handler saw a gap of 263,863 messages. The packets arrived and were dropped at the socket buffer (`RcvbufErrors` 5,938): the reader was descheduled.

**What it changed.** Before this session the handler repaired scenario B by re-request alone. Across three runs that took 17,393, 46,714 and 70,172 round trips, and the middle run never converged: the session ended with 1,678,318 messages skipped. A re-request reply holds one datagram, about 45 messages, so recovery ran at roughly 1.25M msg/s against a feed arriving at 2M msg/s. The handler now goes straight to a snapshot when a gap spans more than 200,000 messages (`--snapshot-gap`, about what the stash can hold). The same fault is then repaired by one TCP connection in about 50 ms, and every book checksum after it matches.

## 2. strace: how long does each call take, and is anything else on the hot path?

`sudo tools/diag_strace.sh` attaches to a handler under a 1M msg/s feed. strace slows the traced process many times over, so none of its timings are performance numbers.

**`strace -c -f -p <pid>` for 3 s of steady feed, before the fix:**

```
% time     seconds  usecs/call     calls    errors syscall
 44.23    0.747999      373999         2           clock_nanosleep     <- main thread's 1 s status sleep
 38.83    0.656656          24     26629     24070 recvmmsg            <- reader thread
 15.54    0.262711      262711         1           restart_syscall
  1.23    0.020837          18      1152      1018 recvfrom            <- processor thread
  0.17    0.002821          21       134           sendto              <- 134 re-requests
```

The `recvfrom` line should not be there. While a gap was open the processor thread polled the re-request socket on every loop, including the 500 µs reorder wait before any request had been sent: 1,018 empty calls for 134 gaps, and far more without strace slowing the loop.

**After the fix:**

```
 51.02    0.757706      378853         2           clock_nanosleep
 38.15    0.566603          33     17022     14216 recvmmsg
  8.89    0.132057      132057         1           restart_syscall
  1.93    0.028694         214       134           sendto
```

The processor thread's only syscall is one `sendto` per re-request. Replies are now received by the reader thread, which already owns the multicast socket and adds the unicast socket to the same `epoll` set, and they reach the processor through the ring marked as retransmissions. The sequencer treats them exactly like live packets.

**`strace -f -T -e trace=recvmmsg,epoll_wait`** across a 1.2 s feed stall confirms the reader's idle behaviour: `recvmmsg` returning `EAGAIN` while it spins, then `epoll_wait(…, 1)` at about 1.1 ms a call once the spin budget runs out. Under strace it collected about 25 datagrams per successful `recvmmsg`.

## 3. A clock that ran 2.8% slow

**Symptom.** In the fault harness, one or two trials in 20 of each timer-bound scenario came out about 1.2 s late: a feed stall detected at 1,962 ms instead of 749 ms, a 2,500 ms gateway hang recovered at 3,725 ms.

**Narrowing it down.**

- The handler's own measurement of the silence, on its monotonic clock, was 750 ms in every trial, including the late ones. The simulator's 3,300 ms sleep showed as 4,513 ms between its own wall-clock stamps. So the wall clock had jumped, not the handler.
- Watching `CLOCK_REALTIME` against `CLOCK_MONOTONIC` in the guest: a forward step of 0.8–0.9 s about every 32 s, idle or loaded. `systemd-timesyncd` polls every 32 s.
- Against the Windows host's clock: 60.060 host seconds, 58.393 guest `CLOCK_MONOTONIC` seconds. The guest ran 2.77% slow.
- Reading the raw TSC from the guest against the host: exactly 2,688.0 MHz, and `CLOCK_MONOTONIC_RAW` ×1.0000, while `CLOCK_MONOTONIC` wandered between ×0.92 and ×1.00. So the hardware time was right and something was slewing the disciplined clock.
- `adjtimex` showed the kernel `tick` being rewritten every few seconds: 10,000 µs nominal, down to 9,167 µs, an 8.33% slew.

**Cause.** WSL slews the guest clock toward the Windows clock. `systemd-timesyncd` steps it toward NTP. The two references were about a second apart, so each kept undoing the other.

**Consequence.** Every rate measured until then was about 2.8% too high and every per-message cost a few percent too low. A "20 s run at 10.00M msg/s" had really been about 9.73M. All of those results were discarded and re-measured.

**Changes.**

- `now_ns()` is `CLOCK_MONOTONIC_RAW`. Pacing, rates, timeouts and TSC calibration all use it.
- Every event carries `mono_ns` as well as the wall-clock `ts_ns`. `fault_report.py` joins same-host logs on `mono_ns` and reports any trial where the two clocks disagree.
- `tools/check_clock.py` runs before each series and fails if anything is slewing or stepping the clock. `tools/wsl_clock_check.ps1` checks the guest's raw clock against the Windows host, which is the only way to know the time base itself is right.
- In the WSL distro, `systemctl disable --now systemd-timesyncd`, leaving WSL's host sync as the single agent. Afterwards the guest's raw, monotonic and wall clocks all read ×1.0000 against the host.

## 4. Pause-loop exits: two busy threads costing five host cores

**Symptom.** The same 10M msg/s step passed, then failed minutes later, with decode cost drifting between 57 and 100 ns per message.

**Narrowing it down.** Per-logical-processor counters on the Windows side, and `/proc/stat` inside the guest, during a run with two busy guest threads (the simulator's pacing loop and a one-thread handler):

| | Guest view | Host view |
| --- | --- | --- |
| Spin loops execute `pause` | 2.02 vCPUs busy, the rest idle | 4.9 cores busy, every E-core 26–40% busy |
| Spin loops without `pause` | the same | 2.6 cores busy, E-cores near idle |

With three busy guest threads the host figures were 6.8 and 4.2 cores. The host's own applications accounted for about 1.2 cores in each case.

**Cause.** A tight `pause` loop is what a hypervisor's pause-loop exiting looks for. Each spinning vCPU trapped into the hypervisor every few microseconds and was rescheduled, often onto another core, which is where the extra host cores went.

**Change.** `spin_wait()` in `include/tf/mem.hpp` executes `pause` on bare metal and spins without it when CPUID reports a hypervisor. `TF_SPIN=pause` or `TF_SPIN=plain` overrides the choice, and each binary prints which it is using.

**Effect.** Measured on the corrected clock, 20 s steps, three sweeps per handler mode (the sweeps taken with `pause` are kept in `results/diag/spin-with-pause/`):

| Step | With `pause` in the spin loops | Without |
| --- | --- | --- |
| 10M msg/s | passed 4 of 9 | passed 9 of 9 |
| 12M msg/s | passed 0 of 9 | passed 9 of 9 |
| 14M msg/s | passed 0 of 9 | passed 6 of 9 (both two-thread modes 3 of 3; one thread is past its capacity) |

**What remains.** This laptop has two fast cores (4.2–4.6 GHz) and eight slower ones (about 3.4 GHz), and pinning inside WSL does not pin to physical cores. With three spinning threads (simulator, reader, processor) one of them lands on a slow core. Letting the reader block (`--spin 0`) cost about 5 ns per message less than letting it spin on this host, and one thread (`--inline`) was cheapest per message but tops out between 12M and 14M.

## Measured and ruled out

These were tested with rotated A/B runs and made no difference on this host beyond run-to-run noise of about 4 ns per message, so none of them is in the code:

- transparent huge pages on or off for the order map and ladders;
- software prefetch of order-map slots on or off, a rolling prefetch distance of 8 to 24 messages, and prefetching the adjacent cache line;
- order map at 12%, 24% or 48% load;
- ring of 512, 4,096 or 65,536 slots;
- prefetching the next ring slots from the processor thread.

Decode cost is about 22–27 ns per message at 50,000 live orders and flat at 51–56 ns from 500,000 to 2,000,000. That shape, with no response to huge pages or prefetch, is consistent with the hypervisor's page-table walks limiting each order-map access, but that explanation was not confirmed with hardware counters, which WSL does not expose.

## Diagnostics by symptom

| Symptom | Command | What it answers |
| --- | --- | --- |
| Gaps, but no kernel drops | `sudo tools/diag_tcpdump.sh`, or `tcpdump -i <if> -w cap.pcap udp port 30001` then `tools/pcap_seqcheck.py cap.pcap --handler-json handler.json` | Is the gap on the wire, or only in the handler? |
| `RcvbufErrors` rising | handler report line `loss counters`; `ss -uampn` | Is the reader too slow or being descheduled? |
| Reader stalls, stray syscalls | `sudo tools/diag_strace.sh`, or `strace -f -T -e trace=recvmmsg,epoll_wait -p <pid>` | How long each call takes, and whether any other syscall is on the hot path |
| Timings that do not add up | `tools/check_clock.py`; under WSL `tools\wsl_clock_check.ps1` | Is anything stepping or slewing the clock? Is the time base itself right? |
| Throughput varies run to run in a VM | host-side per-core counters; `TF_SPIN=plain` against `TF_SPIN=pause` | Is the hypervisor trapping the spin loops? Are busy threads sharing fast cores? |
| Book suspected wrong | handler report line `book`: `checksums ok N bad M`; `tools/verify_book.py` on a `dump_book` directory | Does the book still match the publisher's, at full speed and against an independent rebuild? |
