// Feed handler.
//
//   reader thread     epoll + recvmmsg straight into the packet ring's slots, from
//                     the multicast socket and, while a re-request is out, from
//                     the unicast socket its replies come back on
//   processor thread  sequence check -> in-place decode -> L2 book, plus gap
//                     recovery (re-request, then snapshot) and silence detection.
//                     It never makes a receive syscall: every packet, live or
//                     retransmitted, reaches it through the ring
//   writer thread     drains a second SPSC queue of ticks into the mmap store
//
//   feed_handler --group 239.1.1.1 --port 30001 --iface 127.0.0.1
//                [--cpu-reader N] [--cpu-proc N] [--cpu-writer N] [--inline]
//                [--rcvbuf BYTES] [--busy-poll US] [--spin N] [--ring-log2 16]
//                [--symbols 256] [--orders-log2 21] [--silence-ms 750] [--req-ip IP]
//                [--snapshot] [--snapshot-gap N] [--ticks DIR --tick-mode bbo|all]
//                [--rxts] [--e2e] [--sample-msgs N] [--warmup-secs S]
//                [--events FILE] [--json FILE] [--secs S] [--gate] [--quiet]
//
//   --inline    one thread, run to completion: the reader calls the processor itself
//   --snapshot  resync from the simulator's TCP snapshot service (port + 2) on a late
//               join, when re-requests give up, or when a gap spans more than
//               --snapshot-gap messages (default 200,000, about what the stash holds);
//               without it a range that cannot be re-requested is skipped
//   --rxts      kernel receive timestamps (SO_TIMESTAMPNS): measures wire-to-book
//   --e2e       the simulator was started with --stamp: measures send-to-book
//   --warmup-secs  discard this much of the run before measuring rate, cost and latency
//               (one full cycle warms caches and page tables); loss counters still cover the whole run
//   --gate      exit non-zero unless the run had 0 gaps, 0 kernel drops and 0 checksum mismatches
//
// Stops on SIGINT, after --secs, or when the feed sends end-of-session.
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <linux/sock_diag.h>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>
#include "tf/args.hpp"
#include "tf/book.hpp"
#include "tf/clock.hpp"
#include "tf/events.hpp"
#include "tf/hist.hpp"
#include "tf/mem.hpp"
#include "tf/sequencer.hpp"
#include "tf/spsc.hpp"
#include "tf/tick_store.hpp"

using namespace tf;

static std::atomic<bool> g_stop{false};
static EventLog g_ev;
static void on_signal(int) { g_stop.store(true); }

// Kernel-side loss counters for this network namespace.
struct KernelCounters {
  uint64_t rcvbuf_errors = 0;  // /proc/net/snmp Udp RcvbufErrors: a socket buffer was full
  uint64_t softnet_drops = 0;  // /proc/net/softnet_stat column 2: the per-CPU backlog was full
};
static KernelCounters kernel_counters() {
  KernelCounters k;
  if (FILE* f = std::fopen("/proc/net/snmp", "r")) {
    char line[512];
    unsigned long long v[5];
    while (std::fgets(line, sizeof line, f))
      if (std::sscanf(line, "Udp: %llu %llu %llu %llu %llu", &v[0], &v[1], &v[2], &v[3], &v[4]) == 5) {
        k.rcvbuf_errors = v[4];  // InDatagrams NoPorts InErrors OutDatagrams RcvbufErrors
        break;
      }
    std::fclose(f);
  }
  if (FILE* f = std::fopen("/proc/net/softnet_stat", "r")) {
    char line[512];
    unsigned a, b;
    while (std::fgets(line, sizeof line, f))
      if (std::sscanf(line, "%x %x", &a, &b) == 2) k.softnet_drops += b;
    std::fclose(f);
  }
  return k;
}
// Datagrams this one socket dropped because its buffer was full.
static uint64_t socket_drops(int fd) {
  uint32_t mem[SK_MEMINFO_VARS] = {};
  socklen_t l = sizeof mem;
  if (getsockopt(fd, SOL_SOCKET, SO_MEMINFO, mem, &l) < 0) return 0;
  return mem[SK_MEMINFO_DROPS];
}

struct FeedSink {
  L2Engine& eng;
  const TscClock& clk;
  int req_fd = -1;
  sockaddr_in req_addr{};
  uint8_t session[mold::kSession] = {};
  uint64_t msgs = 0, gaps = 0, gap_msgs = 0, unrecoverable = 0;
  bool want_resync = false;
  bool time_msgs = false;  // time every message of the next packet individually
  Hist h_msg;              // per-message decode + apply, ns
  Hist recover_us;

  FeedSink(L2Engine& e, const TscClock& c) : eng(e), clk(c) {}

  void deliver(const uint8_t* pkt, uint32_t len, uint32_t skip) noexcept {
    if (!time_msgs) [[likely]] {
      msgs += process_packet(eng, pkt, len, skip);
    } else {
      msgs += process_blocks(eng, pkt + mold::kHdr, pkt + len, mold::msgs(pkt), skip, [this](const uint8_t* m) noexcept {
        const uint64_t c0 = rdtsc();
        eng.on_message(m);
        h_msg.add(clk.to_ns(rdtsc() - c0));
      });
    }
  }
  void request(uint64_t first, uint16_t count) noexcept {
    uint8_t r[mold::kHdr];
    mold::put_header(r, session, first, count);
    const ssize_t w = sendto(req_fd, r, sizeof r, MSG_DONTWAIT, reinterpret_cast<sockaddr*>(&req_addr), sizeof req_addr);
    (void)w;
  }
  void on_gap_open(uint64_t expected, uint64_t got, uint64_t) noexcept {
    ++gaps;
    gap_msgs += got - expected;
    g_ev.emit("gap_open", expected, got - expected);
  }
  void on_gap_close(uint64_t now, uint64_t opened_at) noexcept {
    recover_us.add((now - opened_at) / 1000);
    g_ev.emit("gap_close", 0, (now - opened_at) / 1000);
  }
  void on_unrecoverable(uint64_t expected, uint64_t upto, uint64_t) noexcept {
    ++unrecoverable;
    want_resync = true;
    g_ev.emit("gap_unrecoverable", expected, upto - expected);
  }
};

struct Handler {
  PacketRing ring;
  RingReader rd;
  L2Engine eng;
  TscClock clk;
  FeedSink sink;
  Sequencer<FeedSink> seq;
  TickQueue* tq = nullptr;

  // configuration
  bool rxts = false, e2e = false, snapshots = false;
  uint64_t snapshot_gap = 200'000;  // a gap spanning more messages than this goes straight to a snapshot; 0 = never
  uint64_t silence_ns = 750'000'000ull;
  unsigned sample_msgs = 64;  // time every message of one packet in this many; 0 = never
  std::string snap_ip;
  int snap_port = 0;

  // Each group below starts on its own cache line, so the reader's counters,
  // the flag the reader polls and the processor's per-packet state never share
  // one. The configuration above is read-only once the threads start.

  // written by the reader thread, read by main
  alignas(64) std::atomic<uint64_t> rx_pkts{0};
  std::atomic<uint64_t> rx_calls{0}, rx_ticks{0}, rx_empty{0}, rx_trunc{0}, ring_full{0}, rx_replies{0};
  std::atomic<bool> reader_done{false};
  // written by the processor, read by the reader: a re-request is out, so the
  // reader should also pull the unicast socket
  alignas(64) std::atomic<bool> want_replies{false};

  // processor-thread state
  alignas(64) uint64_t pkt_no = 0;
  uint64_t pkts = 0, proc_ticks = 0, heartbeats = 0, runts = 0, stale_replies = 0, next_snapshot_try = 0;
  uint64_t session_resets = 0, silences = 0, snapshots_loaded = 0, snapshots_failed = 0, late_joins = 0;
  uint64_t first_data_ns = 0, last_data_ns = 0, last_rx_ns = 0;
  bool synced = false, silent = false;
  // measurement window: everything before it is warm-up and is left out of rate, cost and latency
  uint64_t warmup_ns = 0, feed_start_ns = 0, warmup_msgs = 0, rx_ticks_base = 0, rx_pkts_base = 0, rx_calls_base = 0;
  bool measuring = false;
  Hist h_pkt, h_inproc, h_wire, h_e2e;
  // published for main
  std::atomic<bool> eos{false}, gap_pub{false};
  std::atomic<uint64_t> msgs_pub{0}, gaps_pub{0};

  Handler(unsigned ring_log2, uint32_t symbols, unsigned orders_log2)
      : ring(ring_log2), rd(ring), eng(symbols, orders_log2), sink(eng, clk), seq(sink) {}

  // Snapshot resync: clear the book, load every live order, and carry on from
  // the sequence number the snapshot is valid at. The processor blocks here;
  // the reader keeps filling the ring, and whatever arrived at or below the
  // snapshot's sequence number is dropped as a duplicate afterwards.
  bool load_snapshot() {
    g_ev.emit("snapshot_start", seq.expected(), 0);
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;
    timeval tv{2, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(uint16_t(snap_port));
    a.sin_addr.s_addr = inet_addr(snap_ip.c_str());
    if (connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) { close(fd); return false; }
    std::vector<uint8_t> buf;
    buf.reserve(32u << 20);
    uint8_t chunk[65536];
    for (;;) {
      const ssize_t n = recv(fd, chunk, sizeof chunk, 0);
      if (n > 0) buf.insert(buf.end(), chunk, chunk + n);
      else if (n < 0 && errno == EINTR) continue;
      else break;
    }
    close(fd);
    // The marker is the last block: 'M' | session 10 | sequence 8 | order count 8.
    constexpr size_t kMarker = 2 + 27;
    if (buf.size() < kMarker) return false;
    const uint8_t* mk = buf.data() + buf.size() - kMarker;
    if (be16(mk) != 27 || mk[2] != 'M') return false;
    if (std::memcmp(mk + 3, sink.session, mold::kSession) != 0) return false;  // publisher restarted meanwhile
    const uint64_t valid_at = be64(mk + 13), want = be64(mk + 21);
    eng.clear();
    uint64_t loaded = 0;
    const uint8_t* p = buf.data();
    while (p + 2 <= mk) {
      const uint32_t l = be16(p);
      const uint8_t* m = p + 2;
      p = m + l;
      if (p > mk || l < itch::kAddLen || m[0] != 'A') return false;
      eng.load_order(be16(m + itch::oLocate), be64(m + itch::oRef), m[itch::oAddSide] == 'B', be32(m + itch::oAddShares),
                     be32(m + itch::oAddPrice));
      ++loaded;
    }
    if (loaded != want) return false;
    seq.reset(valid_at + 1);
    ++snapshots_loaded;
    g_ev.emit("snapshot_loaded", valid_at, loaded);
    return true;
  }

  void start_window() {
    measuring = true;
    warmup_msgs = sink.msgs;
    pkts = 0;  // the next data packet stamps first_data_ns
    proc_ticks = 0;
    rx_ticks_base = rx_ticks.load(std::memory_order_relaxed);
    rx_pkts_base = rx_pkts.load(std::memory_order_relaxed);
    rx_calls_base = rx_calls.load(std::memory_order_relaxed);
    h_pkt = Hist();
    h_inproc = Hist();
    h_wire = Hist();
    h_e2e = Hist();
    sink.h_msg = Hist();
  }

  void first_packet(const uint8_t* d, uint64_t now) {
    std::memcpy(sink.session, d, mold::kSession);
    synced = true;
    feed_start_ns = now;
    const uint64_t s = mold::seq(d);
    g_ev.emit("feed_up", s, 0);
    if (s > 1) {  // joined mid-session: the book so far is unknown
      ++late_joins;
      if (!(snapshots && load_snapshot())) {
        if (snapshots) ++snapshots_failed;
        seq.reset(s);  // no snapshot: start from here with an empty book
      }
      g_ev.emit("late_join", s, seq.expected());
    }
    last_rx_ns = now;
  }

  void new_session(const uint8_t* d) {
    // A different session id means the publisher restarted and its sequence
    // numbers start over. Nothing we hold is valid: drop the book and all
    // sequencing state. The new session is replayable from its first message.
    g_ev.emit("session_reset", mold::seq(d), 0);
    const uint64_t t = now_ns();
    std::memcpy(sink.session, d, mold::kSession);
    eng.clear();
    seq.reset(1);
    sink.want_resync = false;
    ++session_resets;
    g_ev.emit("session_resynced", 1, (now_ns() - t) / 1000);
  }

  // Process up to `budget` packets from the ring, then service the slow paths.
  unsigned poll(unsigned budget) {
    const unsigned n = rd.available(budget);
    const uint64_t now = now_ns();
    for (unsigned i = 0; i < n; ++i) {
      Slot& s = rd.slot(i);
      if (s.len < mold::kHdr) [[unlikely]] { ++runts; continue; }
      const uint8_t* d = s.data;
      if (s.src) [[unlikely]] {
        // A unicast retransmission. Same sequencer entry point as the live
        // line; a reply for a session that has since ended is dropped.
        if (synced && std::memcmp(d, sink.session, mold::kSession) == 0) seq.on_packet(d, s.len, now);
        else ++stale_replies;
        continue;
      }
      if (!synced) [[unlikely]] first_packet(d, now);
      else if (std::memcmp(d, sink.session, mold::kSession) != 0) [[unlikely]] new_session(d);
      const uint16_t cnt = mold::count(d);
      if (cnt == mold::kHeartbeat) ++heartbeats;
      else if (cnt == mold::kEndOfSession) eos.store(true, std::memory_order_relaxed);
      ++pkt_no;
      const bool timed = sample_msgs && pkt_no % sample_msgs == 0;
      sink.time_msgs = timed;
      const uint64_t before = sink.msgs;
      const uint64_t c0 = rdtsc();
      seq.on_packet(d, s.len, now);
      const uint64_t c1 = rdtsc();
      proc_ticks += c1 - c0;
      const uint64_t applied = sink.msgs - before;
      if (applied) {
        if (!pkts++) first_data_ns = now;
        last_data_ns = now;
        if (!timed && pkt_no % 7 == 0) {  // sample one packet in 7: a stride that does not alias with batch sizes
          h_pkt.add(clk.to_ns(c1 - c0) / applied);
          h_inproc.add(clk.to_ns(c1 - s.rx_tsc));
          if (rxts && s.rx_wall_ns) {
            const uint64_t w = wall_ns();
            if (w > s.rx_wall_ns) h_wire.add(w - s.rx_wall_ns);
          }
          if (e2e && applied == cnt) {  // first message carries the send time
            const uint64_t sent = be48(d + mold::kHdr + 2 + itch::oTs), tod = wall_ns_of_day();
            if (tod >= sent) h_e2e.add(tod - sent);
          }
        }
      }
    }
    if (n) {
      rd.release(n);  // one release-store per chunk of up to `budget` packets
      last_rx_ns = now;
      if (!measuring && synced && now - feed_start_ns >= warmup_ns) [[unlikely]] start_window();
      if (tq) tq->flush();
      msgs_pub.store(sink.msgs, std::memory_order_relaxed);
      gaps_pub.store(sink.gaps, std::memory_order_relaxed);
      if (silent) {
        silent = false;
        g_ev.emit("feed_resumed", seq.expected(), 0);
      }
    }
    if (seq.gap_open() && snapshots && snapshot_gap && seq.gap_span() > snapshot_gap && now >= next_snapshot_try) [[unlikely]] {
      // Too far behind to refill one datagram at a time: a re-request round
      // trip returns about 45 messages, a snapshot costs the same however much
      // was missed. If the snapshot fails, keep re-requesting and try again.
      g_ev.emit("gap_too_large", seq.expected(), seq.gap_span());
      if (!load_snapshot()) {
        ++snapshots_failed;
        next_snapshot_try = now_ns() + 500'000'000ull;
      }
    }
    if (seq.gap_open()) [[unlikely]] {
      seq.on_timer(now);
      if (sink.want_resync) {
        sink.want_resync = false;
        if (!(snapshots && load_snapshot())) {
          if (snapshots) ++snapshots_failed;
          g_ev.emit("gap_skipped", seq.expected(), 0);
          seq.skip_gap(now_ns());
        }
      }
    }
    if (seq.gap_open() != gap_pub.load(std::memory_order_relaxed)) gap_pub.store(seq.gap_open(), std::memory_order_relaxed);
    if (seq.awaiting_reply() != want_replies.load(std::memory_order_relaxed))
      want_replies.store(seq.awaiting_reply(), std::memory_order_relaxed);
    if (!n && synced && !silent && !eos.load(std::memory_order_relaxed) && now - last_rx_ns > silence_ns) {
      silent = true;  // no data and no heartbeat: the line or the publisher is down
      ++silences;
      g_ev.emit("feed_silent", seq.expected(), (now - last_rx_ns) / 1'000'000);
    }
    return n;
  }
};

static uint64_t cmsg_rx_ns(msghdr& mh) {
  for (cmsghdr* c = CMSG_FIRSTHDR(&mh); c; c = CMSG_NXTHDR(&mh, c))
    if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SCM_TIMESTAMPNS) {
      timespec ts;
      std::memcpy(&ts, CMSG_DATA(c), sizeof ts);
      return uint64_t(ts.tv_sec) * 1'000'000'000ull + uint64_t(ts.tv_nsec);
    }
  return 0;
}

// The reader does one thing: move datagrams from the socket into ring slots.
static void reader(Handler& h, int fd, int cpu, bool inline_mode, unsigned spin) {
  name_thread("tf-reader");
  pin_to_cpu(cpu);
  const int req_fd = h.sink.req_fd;
  const int ep = epoll_create1(0);
  epoll_event ev{};
  ev.events = EPOLLIN;
  ev.data.fd = fd;
  epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev);
  ev.data.fd = req_fd;
  epoll_ctl(ep, EPOLL_CTL_ADD, req_fd, &ev);  // one thread, two sockets: this is where epoll earns its place

  constexpr unsigned B = 64;
  static mmsghdr mm[B];
  static iovec iov[B];
  static char ctl[B][64];
  std::memset(mm, 0, sizeof mm);
  for (unsigned i = 0; i < B; ++i) {
    mm[i].msg_hdr.msg_iov = &iov[i];
    mm[i].msg_hdr.msg_iovlen = 1;
    iov[i].iov_len = sizeof(Slot::data);
  }
  constexpr unsigned R = 16;
  static mmsghdr rmm[R];
  static iovec riov[R];
  std::memset(rmm, 0, sizeof rmm);
  for (unsigned i = 0; i < R; ++i) {
    rmm[i].msg_hdr.msg_iov = &riov[i];
    rmm[i].msg_hdr.msg_iovlen = 1;
    riov[i].iov_len = sizeof(Slot::data);
  }
  RingWriter w(h.ring);
  uint64_t pkts = 0, calls = 0, ticks = 0, empty = 0, replies = 0;
  unsigned idle = 0;

  // Retransmissions arrive unicast on the request socket and go into the same
  // ring, marked, so the processor sees one ordered stream of packets.
  auto pull_replies = [&] {
    const unsigned want = w.reserve(R);
    if (want == 0) return;
    for (unsigned i = 0; i < want; ++i) riov[i].iov_base = w.slot(i).data;
    const int n = recvmmsg(req_fd, rmm, want, MSG_DONTWAIT, nullptr);
    if (n <= 0) return;
    const uint64_t c = rdtsc();
    for (int i = 0; i < n; ++i) {
      Slot& s = w.slot(unsigned(i));
      s.len = rmm[i].msg_len;
      s.rx_tsc = c;
      s.rx_wall_ns = 0;
      s.src = 1;
    }
    w.commit(unsigned(n));
    replies += uint64_t(n);
    h.rx_replies.store(replies, std::memory_order_relaxed);
  };

  while (!g_stop.load(std::memory_order_relaxed)) {
    if (h.want_replies.load(std::memory_order_relaxed)) [[unlikely]] pull_replies();
    const unsigned want = w.reserve(B);
    if (want == 0) {  // the processor is a full ring behind: the kernel buffer takes the hit
      h.ring_full.fetch_add(1, std::memory_order_relaxed);
      if (inline_mode) h.poll(B);
      spin_wait();
      continue;
    }
    for (unsigned i = 0; i < want; ++i) {
      iov[i].iov_base = w.slot(i).data;  // receive straight into ring slots
      if (h.rxts) {
        mm[i].msg_hdr.msg_control = ctl[i];
        mm[i].msg_hdr.msg_controllen = sizeof ctl[i];
      }
    }
    const uint64_t c0 = rdtsc();
    const int n = recvmmsg(fd, mm, want, MSG_DONTWAIT, nullptr);
    if (n > 0) {
      const uint64_t c1 = rdtsc();
      for (int i = 0; i < n; ++i) {
        Slot& s = w.slot(unsigned(i));
        s.len = mm[i].msg_len;
        s.rx_tsc = c1;
        s.rx_wall_ns = h.rxts ? cmsg_rx_ns(mm[i].msg_hdr) : 0;
        s.src = 0;
        if (mm[i].msg_hdr.msg_flags & MSG_TRUNC) h.rx_trunc.fetch_add(1, std::memory_order_relaxed);
      }
      w.commit(unsigned(n));  // one release-store per batch
      pkts += uint64_t(n);
      ++calls;
      ticks += c1 - c0;
      h.rx_pkts.store(pkts, std::memory_order_relaxed);
      h.rx_calls.store(calls, std::memory_order_relaxed);
      h.rx_ticks.store(ticks, std::memory_order_relaxed);
      idle = 0;
      if (inline_mode)
        while (h.poll(B)) {}
    } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      h.rx_empty.store(++empty, std::memory_order_relaxed);
      if (inline_mode) h.poll(B);
      if (++idle < spin) { spin_wait(); continue; }  // packets come in trains: spin briefly
      pull_replies();  // leave nothing readable behind, or epoll would return at once
      epoll_event out;
      epoll_wait(ep, &out, 1, 1);  // quiet line: sleep until readable, or 1 ms so timers keep running
      idle = 0;
    } else if (n < 0 && errno != EINTR) {
      perror("recvmmsg");
      break;
    }
  }
  close(ep);
  h.reader_done.store(true, std::memory_order_release);
}

static void processor(Handler& h, int cpu) {
  name_thread("tf-processor");
  pin_to_cpu(cpu);
  for (;;) {
    if (h.poll(64) == 0) {
      if (h.reader_done.load(std::memory_order_acquire) && h.rd.drained()) break;
      spin_wait();  // dedicated core: busy-poll the ring
    }
  }
}

static void tick_writer(TickQueue& q, const std::string& dir, int cpu, std::atomic<bool>& done, std::atomic<uint64_t>& rows) {
  name_thread("tf-tickwriter");
  pin_to_cpu(cpu);
  TickStore store(dir);
  uint64_t uncommitted = 0;
  for (;;) {
    const size_t n = q.drain([&](const Tick& t) { store.append(t); }, 8192);
    if (n) {
      uncommitted += n;
      if (uncommitted >= 65536) { store.commit(); uncommitted = 0; rows.store(store.rows(), std::memory_order_relaxed); }
      continue;
    }
    if (uncommitted) { store.commit(); uncommitted = 0; rows.store(store.rows(), std::memory_order_relaxed); }
    if (done.load(std::memory_order_acquire)) {
      if (q.drain([&](const Tick& t) { store.append(t); }, 8192) == 0) break;
      continue;
    }
    usleep(200);
  }
  store.close();
  rows.store(store.rows(), std::memory_order_relaxed);
}

int main(int argc, char** argv) {
  const char* group = arg(argc, argv, "--group", "239.1.1.1");
  const int port = int(argi(argc, argv, "--port", 30001));
  const char* iface = arg(argc, argv, "--iface", "127.0.0.1");
  const char* req_ip = arg(argc, argv, "--req-ip", iface);
  const bool inline_mode = flag(argc, argv, "--inline");
  const bool quiet = flag(argc, argv, "--quiet");
  const bool gate = flag(argc, argv, "--gate");
  const int cpu_reader = int(argi(argc, argv, "--cpu-reader", -1));
  const int cpu_proc = int(argi(argc, argv, "--cpu-proc", -1));
  const int cpu_writer = int(argi(argc, argv, "--cpu-writer", -1));
  const double secs = argf(argc, argv, "--secs", 0);
  const int busy_poll = int(argi(argc, argv, "--busy-poll", 0));
  const unsigned spin = unsigned(argi(argc, argv, "--spin", 2000));
  int rcvbuf = int(argi(argc, argv, "--rcvbuf", 64 << 20));
  const char* tick_dir = arg(argc, argv, "--ticks", nullptr);
  const char* tick_mode_s = arg(argc, argv, "--tick-mode", "bbo");
  const char* json_path = arg(argc, argv, "--json", nullptr);
  if (!g_ev.open(arg(argc, argv, "--events", nullptr), "handler")) { perror("--events"); return 1; }
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  Handler h(unsigned(argi(argc, argv, "--ring-log2", 16)), uint32_t(argi(argc, argv, "--symbols", 256)),
            unsigned(argi(argc, argv, "--orders-log2", 21)));
  h.rxts = flag(argc, argv, "--rxts");
  h.e2e = flag(argc, argv, "--e2e");
  h.snapshots = flag(argc, argv, "--snapshot");
  h.snapshot_gap = uint64_t(argi(argc, argv, "--snapshot-gap", 200'000));
  h.snap_ip = req_ip;
  h.snap_port = port + 2;
  h.silence_ns = uint64_t(argf(argc, argv, "--silence-ms", 750) * 1e6);
  h.sample_msgs = unsigned(argi(argc, argv, "--sample-msgs", 64));
  const double warmup_secs = argf(argc, argv, "--warmup-secs", 0);
  h.warmup_ns = uint64_t(warmup_secs * 1e9);
  h.measuring = h.warmup_ns == 0;  // no warm-up asked for: measure from the first packet
  if (flag(argc, argv, "--no-prefetch")) h.eng.set_prefetch(false);

  // Tick path: book thread -> SPSC queue -> writer thread -> mmap columns.
  std::unique_ptr<TickQueue> tq;
  std::atomic<bool> ticks_done{false};
  std::atomic<uint64_t> tick_rows{0};
  std::thread tw;
  if (tick_dir) {
    const TickMode mode = std::strcmp(tick_mode_s, "all") == 0 ? TickMode::All : TickMode::Bbo;
    tq = std::make_unique<TickQueue>(unsigned(argi(argc, argv, "--tick-queue-log2", 21)));
    h.tq = tq.get();
    h.eng.set_ticks(tq.get(), mode);
    tw = std::thread(tick_writer, std::ref(*tq), std::string(tick_dir), cpu_writer, std::ref(ticks_done), std::ref(tick_rows));
  }

  // Multicast receive socket, in this order.
  const int fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  // SO_RCVBUFFORCE needs CAP_NET_ADMIN and ignores rmem_max; fall back to SO_RCVBUF.
  if (setsockopt(fd, SOL_SOCKET, SO_RCVBUFFORCE, &rcvbuf, sizeof rcvbuf) < 0)
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof rcvbuf);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(uint16_t(port));
  a.sin_addr.s_addr = inet_addr(group);  // bind to the group, not INADDR_ANY: other groups on this port stay out
  if (bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) { perror("bind"); return 1; }
  ip_mreqn mr{};
  mr.imr_multiaddr.s_addr = inet_addr(group);
  mr.imr_address.s_addr = inet_addr(iface);  // join on the feed interface; never let the default route choose
  if (setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mr, sizeof mr) < 0) { perror("IP_ADD_MEMBERSHIP"); return 1; }
  if (h.rxts) setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &one, sizeof one);
  if (busy_poll > 0) setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &busy_poll, sizeof busy_poll);
  socklen_t sl = sizeof rcvbuf;
  getsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf, &sl);

  // Unicast socket for re-requests; replies come back to it.
  h.sink.req_fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
  h.sink.req_addr.sin_family = AF_INET;
  h.sink.req_addr.sin_port = htons(uint16_t(port + 1));
  h.sink.req_addr.sin_addr.s_addr = inet_addr(req_ip);

  // What two back-to-back TSC reads cost: included in every per-message sample.
  uint64_t timer_ticks = ~0ull;
  for (int i = 0; i < 10000; ++i) {
    const uint64_t c0 = rdtsc(), c1 = rdtsc();
    if (c1 - c0 < timer_ticks) timer_ticks = c1 - c0;
  }

  const KernelCounters k0 = kernel_counters();
  std::printf("handler: %s:%d on %s, SO_RCVBUF %d MiB, ring %llu slots x %zu B, order map %zu slots, %s%s%s, spin: %s\n", group,
              port, iface, rcvbuf >> 20, (unsigned long long)h.ring.capacity(), sizeof(Slot), h.eng.order_slots(),
              inline_mode ? "inline (1 thread)" : "reader + processor (2 threads)", tick_dir ? ", tick store on" : "",
              h.snapshots ? ", snapshot resync on" : "", spin_mode());
  std::fflush(stdout);

  std::thread tr(reader, std::ref(h), fd, cpu_reader, inline_mode, spin);
  std::thread tp;
  if (!inline_mode) tp = std::thread(processor, std::ref(h), cpu_proc);

  // Main thread: one line per second, and the stop conditions.
  const uint64_t t0 = now_ns();
  uint64_t last_msgs = 0, last_pkts = 0, peak = 0, eos_at = 0;
  while (!g_stop.load()) {
    usleep(1'000'000);
    const uint64_t m = h.msgs_pub.load(std::memory_order_relaxed), p = h.rx_pkts.load(std::memory_order_relaxed);
    if (m != last_msgs && !quiet) {
      std::printf("  %5.1fs  %6.2f M msg/s  %4llu k pkt/s  gaps %llu\n", double(now_ns() - t0) / 1e9,
                  double(m - last_msgs) / 1e6, (unsigned long long)(p - last_pkts) / 1000,
                  (unsigned long long)h.gaps_pub.load(std::memory_order_relaxed));
      std::fflush(stdout);
    }
    if (m - last_msgs > peak) peak = m - last_msgs;
    last_msgs = m;
    last_pkts = p;
    if (secs > 0 && double(now_ns() - t0) / 1e9 >= secs) break;
    if (h.eos.load() && !eos_at) eos_at = now_ns();
    if (eos_at && (!h.gap_pub.load() || now_ns() - eos_at > 2'000'000'000ull)) break;
  }
  g_stop.store(true);
  tr.join();
  if (tp.joinable()) tp.join();
  if (tw.joinable()) {
    if (h.tq) h.tq->flush();
    ticks_done.store(true, std::memory_order_release);
    tw.join();
  }

  const KernelCounters k1 = kernel_counters();
  const uint64_t rcvbuf_errors = k1.rcvbuf_errors - k0.rcvbuf_errors, softnet = k1.softnet_drops - k0.softnet_drops;
  const uint64_t sock_drops = socket_drops(fd);
  const double el = double(h.last_data_ns - h.first_data_ns) / 1e9;  // first data packet -> last data packet
  const EngineStats& st = h.eng.stats();
  // Rate, cost and latency cover the measurement window; loss counters cover the whole run.
  const uint64_t rxp = h.rx_pkts.load() - h.rx_pkts_base, rxc = h.rx_calls.load() - h.rx_calls_base;
  const uint64_t msgs = h.sink.msgs - h.warmup_msgs;
  const double rx_ns = h.clk.to_ns_f(h.rx_ticks.load() - h.rx_ticks_base), pr_ns = h.clk.to_ns_f(h.proc_ticks);
  const double rate = el > 0 ? double(msgs) / el : 0.0;
  const double rx_per = msgs ? rx_ns / double(msgs) : 0, pr_per = msgs ? pr_ns / double(msgs) : 0;
  const bool pass = h.sink.gaps == 0 && rcvbuf_errors == 0 && sock_drops == 0 && st.chk_bad == 0 && msgs > 0;

  std::printf("\n==== feed handler report ====\n");
  std::printf("messages applied   %llu in %.2f s = %.2f M msg/s average, %.2f M msg/s peak second", (unsigned long long)msgs,
              el, rate / 1e6, double(peak) / 1e6);
  if (h.warmup_msgs) std::printf("  (after discarding %.1f s / %llu msgs of warm-up)", warmup_secs, (unsigned long long)h.warmup_msgs);
  std::printf("\n");
  std::printf("packets            %llu received, %.1f per recvmmsg call (%llu calls, %llu empty polls), %llu heartbeats, %llu truncated, %llu runts\n",
              (unsigned long long)rxp, rxc ? double(rxp) / double(rxc) : 0.0, (unsigned long long)rxc,
              (unsigned long long)h.rx_empty.load(), (unsigned long long)h.heartbeats, (unsigned long long)h.rx_trunc.load(),
              (unsigned long long)h.runts);
  std::printf("sequencing         gaps %llu (%llu msgs), re-requests %llu, replies %llu (%llu stale), duplicates %llu, "
              "unrecoverable %llu, skipped msgs %llu, stash drops %llu\n",
              (unsigned long long)h.sink.gaps, (unsigned long long)h.sink.gap_msgs, (unsigned long long)h.seq.requests(),
              (unsigned long long)h.rx_replies.load(), (unsigned long long)h.stale_replies,
              (unsigned long long)h.seq.duplicates(), (unsigned long long)h.sink.unrecoverable,
              (unsigned long long)h.seq.skipped(), (unsigned long long)h.seq.stash_drops());
  std::printf("loss counters      kernel RcvbufErrors %llu, socket drops %llu, softnet backlog drops %llu, ring-full spins %llu\n",
              (unsigned long long)rcvbuf_errors, (unsigned long long)sock_drops, (unsigned long long)softnet,
              (unsigned long long)h.ring_full.load());
  std::printf("session            feed silences %llu, session resets %llu, late joins %llu, snapshots loaded %llu (failed %llu)\n",
              (unsigned long long)h.silences, (unsigned long long)h.session_resets, (unsigned long long)h.late_joins,
              (unsigned long long)h.snapshots_loaded, (unsigned long long)h.snapshots_failed);
  std::printf("book               live orders %zu, checksums ok %llu bad %llu, unknown_ref %llu, out_of_window %llu, malformed %llu, "
              "dup_add %llu, overfill %llu, ignored %llu\n",
              h.eng.live_orders(), (unsigned long long)st.chk_ok, (unsigned long long)st.chk_bad,
              (unsigned long long)st.unknown_ref, (unsigned long long)st.out_of_window, (unsigned long long)st.malformed,
              (unsigned long long)st.dup_add, (unsigned long long)st.overfill, (unsigned long long)st.ignored);
  std::printf("message mix        add %llu, delete %llu, replace %llu, execute %llu, cancel %llu\n", (unsigned long long)st.add,
              (unsigned long long)st.del, (unsigned long long)st.replace, (unsigned long long)st.exec,
              (unsigned long long)st.cancel);
  if (tick_dir)
    std::printf("tick store         %llu rows written to %s (%s), %llu dropped at the queue\n",
                (unsigned long long)tick_rows.load(), tick_dir, tick_mode_s, (unsigned long long)st.tick_drops);
  if (msgs) {
    std::printf("cost per message   recvmmsg %.1f ns + sequence/decode/apply %.1f ns = %.1f ns full path\n", rx_per, pr_per,
                rx_per + pr_per);
    std::printf("cost per packet    recvmmsg %.0f ns, sequence/decode/apply %.0f ns\n", rxp ? rx_ns / double(rxp) : 0.0,
                h.pkts ? pr_ns / double(h.pkts) : 0.0);
  }
  std::printf("latency (timer overhead of %.1f ns is included in each per-message sample)\n", h.clk.to_ns_f(timer_ticks));
  h.sink.h_msg.print("decode+apply per message", "ns");
  h.h_pkt.print("decode+apply per msg, packet mean", "ns");
  h.h_inproc.print("recvmmsg return -> book updated", "ns");
  if (h.rxts) h.h_wire.print("kernel rx stamp -> book updated", "ns");
  if (h.e2e) h.h_e2e.print("sender stamp -> book updated", "ns");
  if (h.sink.recover_us.count()) h.sink.recover_us.print("gap open -> gap closed", "us");
  std::printf("RESULT             %s (gate: 0 gaps, 0 RcvbufErrors, 0 socket drops, 0 checksum mismatches)\n", pass ? "PASS" : "FAIL");

  if (json_path) {
    if (FILE* f = std::fopen(json_path, "w")) {
      std::fprintf(f, "{\"msgs\":%llu,\"secs\":%.4f,\"rate\":%.0f,\"peak_second\":%llu,\"packets\":%llu,\"pkts_per_recvmmsg\":%.2f,",
                   (unsigned long long)msgs, el, rate, (unsigned long long)peak, (unsigned long long)rxp,
                   rxc ? double(rxp) / double(rxc) : 0.0);
      std::fprintf(f, "\"warmup_secs\":%.2f,\"warmup_msgs\":%llu,\"total_msgs\":%llu,", warmup_secs,
                   (unsigned long long)h.warmup_msgs, (unsigned long long)h.sink.msgs);
      std::fprintf(f, "\"gaps\":%llu,\"gap_msgs\":%llu,\"rerequests\":%llu,\"duplicates\":%llu,\"unrecoverable\":%llu,\"skipped\":%llu,",
                   (unsigned long long)h.sink.gaps, (unsigned long long)h.sink.gap_msgs, (unsigned long long)h.seq.requests(),
                   (unsigned long long)h.seq.duplicates(), (unsigned long long)h.sink.unrecoverable,
                   (unsigned long long)h.seq.skipped());
      std::fprintf(f, "\"rcvbuf_errors\":%llu,\"socket_drops\":%llu,\"softnet_drops\":%llu,\"ring_full\":%llu,",
                   (unsigned long long)rcvbuf_errors, (unsigned long long)sock_drops, (unsigned long long)softnet,
                   (unsigned long long)h.ring_full.load());
      std::fprintf(f, "\"silences\":%llu,\"session_resets\":%llu,\"late_joins\":%llu,\"snapshots\":%llu,",
                   (unsigned long long)h.silences, (unsigned long long)h.session_resets, (unsigned long long)h.late_joins,
                   (unsigned long long)h.snapshots_loaded);
      std::fprintf(f, "\"live_orders\":%zu,\"chk_ok\":%llu,\"chk_bad\":%llu,\"unknown_ref\":%llu,\"out_of_window\":%llu,\"malformed\":%llu,",
                   h.eng.live_orders(), (unsigned long long)st.chk_ok, (unsigned long long)st.chk_bad,
                   (unsigned long long)st.unknown_ref, (unsigned long long)st.out_of_window, (unsigned long long)st.malformed);
      std::fprintf(f, "\"tick_rows\":%llu,\"tick_drops\":%llu,", (unsigned long long)tick_rows.load(),
                   (unsigned long long)st.tick_drops);
      std::fprintf(f, "\"recvmmsg_ns_per_msg\":%.2f,\"apply_ns_per_msg\":%.2f,\"full_path_ns_per_msg\":%.2f,\"timer_overhead_ns\":%.2f,",
                   rx_per, pr_per, rx_per + pr_per, h.clk.to_ns_f(timer_ticks));
      std::fprintf(f, "\"threads\":%d,\"msg_ns\":%s,\"pkt_ns_per_msg\":%s,\"inproc_ns\":%s,\"wire_ns\":%s,\"e2e_ns\":%s,\"recover_us\":%s,",
                   inline_mode ? 1 : 2, h.sink.h_msg.json().c_str(), h.h_pkt.json().c_str(), h.h_inproc.json().c_str(),
                   h.h_wire.json().c_str(), h.h_e2e.json().c_str(), h.sink.recover_us.json().c_str());
      std::fprintf(f, "\"pass\":%s}\n", pass ? "true" : "false");
      std::fclose(f);
    }
  }
  close(fd);
  return gate && !pass ? 1 : 0;
}
