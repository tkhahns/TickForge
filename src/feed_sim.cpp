// Feed simulator: the "exchange".
//
// Generates one order-flow cycle offline, then replays it over UDP multicast
// at a target message rate. The send loop only writes a MoldUDP64 header in
// front of each pre-built packet and calls sendmmsg. A second thread answers
// MoldUDP64 re-requests on the next UDP port, and a third serves book
// snapshots over TCP on the port after that. Faults are injected at the
// source and logged with wall-clock timestamps.
//
//   feed_sim --group 239.1.1.1 --port 30001 --iface 127.0.0.1 --rate 10000000 --secs 20
//            [--cpu N] [--batch 32] [--live 500000] [--symbols 256] [--msgs 16000000] [--seed 42]
//            [--stamp] [--no-loop] [--events FILE] [--json FILE] [--quiet]
//   faults:  [--drop-every N] [--swap-every N] [--dup-every N]
//            [--burst-at SEC --burst-pkts K]
//            [--stall-at SEC --stall-ms MS --stall-count N]
//            [--reset-at SEC --reset-gap-ms MS --reset-count N]
//            [--fault-gap SEC]            seconds between repeated stalls / resets
//            [--rr-off] [--rr-drop-every N]   re-request server: silent / loses every Nth reply
//
//   --batch   packets per sendmmsg, which is the burst size the receiver sees:
//             32 for throughput runs, 1 for latency runs
//   --stamp   write the send time into the timestamp of each packet's first
//             message, so the handler can measure end-to-end latency (--e2e)
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include "tf/args.hpp"
#include "tf/clock.hpp"
#include "tf/events.hpp"
#include "tf/gen.hpp"
#include "tf/mem.hpp"
#include "tf/order_map.hpp"

using namespace tf;

static std::atomic<bool> g_stop{false};
// Publisher state read by the re-request and snapshot threads. `g_epoch` is a
// seqlock: odd while the publisher is "down" or changing session, so the
// helper threads never answer from a half-updated view.
static std::atomic<uint64_t> g_epoch{0};
static std::atomic<uint32_t> g_session_no{1};
static std::atomic<uint64_t> g_next_seq{1};  // first sequence number not yet sent, this session
static std::atomic<uint64_t> g_seq_base{0};  // cycle index that sequence number 1 of this session maps to
static EventLog g_ev;

static void on_signal(int) { g_stop.store(true); }

struct PubView {
  uint32_t session_no;
  uint64_t next_seq, base;
};
static bool read_view(PubView& v) {
  const uint64_t e1 = g_epoch.load(std::memory_order_acquire);
  if (e1 & 1) return false;
  v.session_no = g_session_no.load(std::memory_order_acquire);
  v.next_seq = g_next_seq.load(std::memory_order_acquire);
  v.base = g_seq_base.load(std::memory_order_acquire);
  return g_epoch.load(std::memory_order_acquire) == e1;
}

static void sleep_ns(uint64_t ns) {
  const uint64_t until = now_ns() + ns;
  while (!g_stop.load(std::memory_order_relaxed) && now_ns() < until) usleep(200);
}

// ---- MoldUDP64 re-request server --------------------------------------------
// One reply datagram per request, holding as many whole messages as fit,
// starting exactly at the requested sequence number. The client asks again
// for the rest.
static void rerequest_server(const Cycle& cy, const char* ip, int port, bool off, uint64_t drop_every) {
  name_thread("tf-rerequest");
  const int fd = socket(AF_INET, SOCK_DGRAM, 0);
  int one = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(uint16_t(port));
  a.sin_addr.s_addr = inet_addr(ip);
  if (bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) { perror("re-request bind"); return; }
  timeval tv{0, 100'000};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  uint8_t req[64], out[1500];
  uint64_t served = 0;
  while (!g_stop.load(std::memory_order_relaxed)) {
    sockaddr_in from{};
    socklen_t fl = sizeof from;
    const ssize_t n = recvfrom(fd, req, sizeof req, 0, reinterpret_cast<sockaddr*>(&from), &fl);
    if (n < ssize_t(mold::kHdr) || off) continue;
    PubView v;
    if (!read_view(v)) continue;  // publisher is down
    uint8_t session[mold::kSession];
    mold::make_session(session, v.session_no);
    if (std::memcmp(req, session, mold::kSession) != 0) continue;  // a session that no longer exists
    const uint64_t seq = mold::seq(req);
    uint64_t want = mold::count(req);
    if (seq == 0 || seq >= v.next_seq) continue;  // not sent yet: nothing to retransmit
    if (seq + want > v.next_seq) want = v.next_seq - seq;
    if (drop_every && ++served % drop_every == 0) continue;  // injected: this reply is lost

    const uint64_t pos = (v.base + seq - 1) % cy.msgs;  // where that message sits in the cycle
    size_t pi = cy.packet_of(pos);
    uint64_t skip = pos - cy.pkts[pi].first;
    uint32_t len = mold::kHdr, cnt = 0;
    bool full = false;
    while (cnt < want && !full) {
      const PacketIdx& p = cy.pkts[pi];
      const uint8_t* q = cy.body(pi);
      for (uint32_t k = 0; k < p.count && cnt < want; ++k) {
        const uint32_t l = be16(q);
        if (skip) { --skip; q += 2 + l; continue; }
        if (len + 2 + l > mold::kMaxDatagram) { full = true; break; }
        std::memcpy(out + len, q, 2 + l);
        len += 2 + l;
        ++cnt;
        q += 2 + l;
      }
      if (++pi == cy.pkts.size()) pi = 0;
    }
    mold::put_header(out, session, seq, uint16_t(cnt));
    sendto(fd, out, len, 0, reinterpret_cast<sockaddr*>(&from), fl);
  }
  close(fd);
}

// ---- Snapshot server ---------------------------------------------------------
// On each TCP connection: every live order as an 'A' message block, then a
// marker block  'M' | session 10 | sequence 8 | order count 8  naming the
// last sequence number the snapshot includes, then close.
//
// The publisher keeps no book while sending. The cycle starts from an empty
// book and is deterministic, so the state at any point is rebuilt by replaying
// the cycle up to that point; the thread keeps its last state and rolls it
// forward when the next request is later in the same cycle.
struct SnapOrder {
  uint64_t ref;
  uint32_t px_side;
  uint32_t qty;
  uint32_t locate;
  uint32_t pad_;
};

static void snapshot_server(const Cycle& cy, const char* ip, int port) {
  name_thread("tf-snapshot");
  const int lfd = socket(AF_INET, SOCK_STREAM, 0);
  int one = 1;
  setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(uint16_t(port));
  a.sin_addr.s_addr = inet_addr(ip);
  if (bind(lfd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0 || listen(lfd, 8) < 0) { perror("snapshot listen"); return; }

  unsigned log2 = 12;
  while ((uint64_t(1) << log2) < uint64_t(cy.peak_live) * 4) ++log2;
  FlatMap<SnapOrder> map(log2);
  bool valid = false;
  uint32_t st_session = 0;
  uint64_t st_cycle = 0, st_pos = 0;
  std::vector<uint8_t> out;

  auto apply = [&](const uint8_t* m, size_t l) {
    itch::Msg d;
    if (!itch::decode(m, l, d)) return;
    switch (d.type) {
      case 'A': {
        if (SnapOrder* o = map.insert(d.ref)) { o->px_side = d.price | (uint32_t(d.side == 'S') << 31); o->qty = d.shares; o->locate = d.locate; }
        break;
      }
      case 'E': case 'X': {
        if (SnapOrder* o = map.find(d.ref)) { o->qty -= d.shares < o->qty ? d.shares : o->qty; if (!o->qty) map.erase(o); }
        break;
      }
      case 'D': {
        if (SnapOrder* o = map.find(d.ref)) map.erase(o);
        break;
      }
      case 'U': {
        if (SnapOrder* o = map.find(d.ref)) {
          const uint32_t side = o->px_side >> 31, loc = o->locate;
          map.erase(o);
          if (SnapOrder* nw = map.insert(d.new_ref)) { nw->px_side = d.price | (side << 31); nw->qty = d.shares; nw->locate = loc; }
        }
        break;
      }
      default: break;
    }
  };

  while (!g_stop.load(std::memory_order_relaxed)) {
    pollfd pf{lfd, POLLIN, 0};
    if (poll(&pf, 1, 100) <= 0) continue;
    const int fd = accept(lfd, nullptr, nullptr);
    if (fd < 0) continue;
    PubView v;
    if (!read_view(v)) { close(fd); continue; }  // publisher is down: no snapshot to give
    const uint64_t t0 = now_ns();
    const uint64_t last = v.next_seq - 1;        // the snapshot is valid as of this sequence number
    const uint64_t abs = v.base + last;          // cycle messages applied since this session began
    const uint64_t cyc = abs / cy.msgs, pos = abs % cy.msgs;
    if (!(valid && st_session == v.session_no && st_cycle == cyc && st_pos <= pos)) {
      map.clear();
      st_pos = 0;
    }
    cy.for_each_msg(st_pos, pos, apply);
    valid = true;
    st_session = v.session_no;
    st_cycle = cyc;
    st_pos = pos;

    out.clear();
    out.reserve(map.size() * 38 + 64);
    uint8_t m[64];
    map.for_each([&](const SnapOrder& o) {
      char name[8];
      itch::stock_name(uint16_t(o.locate), name);
      const size_t l = itch::enc_add(m + 2, uint16_t(o.locate), 0, o.ref, (o.px_side >> 31) == 0, o.qty, name, o.px_side & 0x7FFFFFFFu);
      put16(m, uint16_t(l));
      out.insert(out.end(), m, m + 2 + l);
    });
    uint8_t mk[2 + 27];
    put16(mk, 27);
    mk[2] = 'M';
    mold::make_session(mk + 3, v.session_no);
    put64(mk + 13, last);
    put64(mk + 21, map.size());
    out.insert(out.end(), mk, mk + sizeof mk);
    size_t off = 0;
    while (off < out.size()) {
      const ssize_t w = send(fd, out.data() + off, out.size() - off, MSG_NOSIGNAL);
      if (w <= 0) { if (w < 0 && errno == EINTR) continue; break; }
      off += size_t(w);
    }
    close(fd);
    g_ev.emit("snapshot_served", last, map.size());
    std::fprintf(stderr, "sim: snapshot at seq %llu: %zu orders, %.1f ms\n", (unsigned long long)last, map.size(),
                 double(now_ns() - t0) / 1e6);
  }
  close(lfd);
}

// A fault that fires at `at` seconds and then again `gap` seconds after each
// one ends, `left` times in all.
struct Schedule {
  double at = -1, gap = 1.5;
  uint64_t left = 0;
  bool due(double el) const { return left && at >= 0 && el >= at; }
  void fired(double el_after) { --left; at = el_after + gap; }
};

int main(int argc, char** argv) {
  GenConfig gc;
  gc.target_live = uint32_t(argi(argc, argv, "--live", 500'000));
  gc.symbols = uint32_t(argi(argc, argv, "--symbols", 256));
  gc.steady_msgs = uint64_t(argi(argc, argv, "--msgs", 16'000'000));
  gc.seed = uint64_t(argi(argc, argv, "--seed", 42));
  gc.chk_every = uint32_t(argi(argc, argv, "--chk-every", 4096));
  const char* group = arg(argc, argv, "--group", "239.1.1.1");
  const int port = int(argi(argc, argv, "--port", 30001));
  const char* iface = arg(argc, argv, "--iface", "127.0.0.1");
  const double rate = argf(argc, argv, "--rate", 1'000'000);
  const double secs = argf(argc, argv, "--secs", 10);
  const bool stamp = flag(argc, argv, "--stamp");
  const bool quiet = flag(argc, argv, "--quiet");
  const uint64_t drop_every = uint64_t(argi(argc, argv, "--drop-every", 0));
  const uint64_t swap_every = uint64_t(argi(argc, argv, "--swap-every", 0));
  const uint64_t dup_every = uint64_t(argi(argc, argv, "--dup-every", 0));
  const double burst_at = argf(argc, argv, "--burst-at", -1);
  const uint64_t burst_pkts = uint64_t(argi(argc, argv, "--burst-pkts", 0));
  const double fault_gap = argf(argc, argv, "--fault-gap", 1.5);
  const double stall_ms = argf(argc, argv, "--stall-ms", 2000);
  const double reset_gap_ms = argf(argc, argv, "--reset-gap-ms", 200);
  Schedule stall{argf(argc, argv, "--stall-at", -1), fault_gap, uint64_t(argi(argc, argv, "--stall-count", 1))};
  Schedule reset{argf(argc, argv, "--reset-at", -1), fault_gap, uint64_t(argi(argc, argv, "--reset-count", 1))};
  const char* json_path = arg(argc, argv, "--json", nullptr);
  if (!g_ev.open(arg(argc, argv, "--events", nullptr), "sim")) { perror("--events"); return 1; }
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  const uint64_t tg = now_ns();
  const Cycle cy = generate(gc);
  if (!quiet) {
    print_cycle(cy);
    std::printf("generated in %.2f s; pacing spin: %s\n", double(now_ns() - tg) / 1e9, spin_mode());
    std::fflush(stdout);
  }
  if (cy.pkts.empty()) { std::fprintf(stderr, "empty cycle\n"); return 1; }

  const int fd = socket(AF_INET, SOCK_DGRAM, 0);
  in_addr ifa{};
  ifa.s_addr = inet_addr(iface);
  unsigned char ttl = 1, loop = flag(argc, argv, "--no-loop") ? 0 : 1;
  int sndbuf = 16 << 20;
  setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &ifa, sizeof ifa);      // the feed interface, never the default route's
  setsockopt(fd, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof ttl);     // stay on the local segment
  setsockopt(fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof loop);  // needed only for same-host tests
  setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof sndbuf);
  sockaddr_in dst{};
  dst.sin_family = AF_INET;
  dst.sin_port = htons(uint16_t(port));
  dst.sin_addr.s_addr = inet_addr(group);
  if (connect(fd, reinterpret_cast<sockaddr*>(&dst), sizeof dst) < 0) { perror("connect"); return 1; }  // no route lookup per send

  std::thread rr(rerequest_server, std::cref(cy), iface, port + 1, flag(argc, argv, "--rr-off"),
                 uint64_t(argi(argc, argv, "--rr-drop-every", 0)));
  std::thread snap(snapshot_server, std::cref(cy), iface, port + 2);
  name_thread("tf-sim-send");
  pin_to_cpu(int(argi(argc, argv, "--cpu", -1)));

  constexpr unsigned kMaxB = 64, kMaxOut = 2 * kMaxB + 2;
  unsigned B = unsigned(argi(argc, argv, "--batch", 32));
  if (B < 1) B = 1;
  if (B > kMaxB) B = kMaxB;
  // The cycle is immutable. Each outgoing packet gets a small scratch prefix:
  // the 20-byte header and, when stamping, the first 13 bytes of the first
  // block (length, type, locate, tracking, timestamp) with the send time
  // written in. The rest of the packet is sent straight from the cycle.
  constexpr size_t kStampLen = 2 + itch::kPrefix;
  static mmsghdr mm[kMaxOut];
  static iovec iov[2 * kMaxOut];
  static uint8_t scratch[kMaxOut][mold::kHdr + kStampLen + 3];
  std::memset(mm, 0, sizeof mm);
  for (unsigned i = 0; i < kMaxOut; ++i) {
    mm[i].msg_hdr.msg_iov = &iov[2 * i];
    mm[i].msg_hdr.msg_iovlen = 2;
  }
  uint8_t session[mold::kSession];
  uint32_t session_no = 1;
  mold::make_session(session, session_no);

  uint64_t seq = 1, k = 0, sent_pkts = 0, sent_bytes = 0, dropped = 0, burst_left = 0, dups = 0, swaps = 0;
  uint64_t total_msgs = 0, heartbeats = 0;
  size_t idx = 0;
  const size_t npk = cy.pkts.size();
  bool have_held = false, burst_done = burst_at < 0;
  size_t held_pkt = 0;
  uint64_t held_seq = 0;
  unsigned nb = 0;
  uint64_t tod = 0;

  auto push = [&](size_t pk, uint64_t pseq) {
    const PacketIdx& p = cy.pkts[pk];
    const uint8_t* body = cy.body(pk);
    uint8_t* s = scratch[nb];
    mold::put_header(s, session, pseq, p.count);
    if (stamp) {
      std::memcpy(s + mold::kHdr, body, kStampLen);
      put48(s + mold::kHdr + 2 + itch::oTs, tod);
      iov[2 * nb] = iovec{s, mold::kHdr + kStampLen};
      iov[2 * nb + 1] = iovec{const_cast<uint8_t*>(body) + kStampLen, size_t(p.len) - kStampLen};
    } else {
      iov[2 * nb] = iovec{s, mold::kHdr};
      iov[2 * nb + 1] = iovec{const_cast<uint8_t*>(body), p.len};
    }
    ++nb;
  };
  auto flush = [&] {
    for (unsigned off = 0; off < nb;) {
      const int n = sendmmsg(fd, mm + off, nb - off, 0);
      if (n < 0) {
        if (errno == EINTR || errno == EAGAIN || errno == ENOBUFS) continue;
        perror("sendmmsg");
        g_stop.store(true);
        break;
      }
      for (int i = 0; i < n; ++i) sent_bytes += mm[off + unsigned(i)].msg_len;
      off += unsigned(n);
    }
    sent_pkts += nb;
    nb = 0;
  };
  auto send_control = [&](uint16_t count) {  // heartbeat or end-of-session: carries the NEXT sequence number
    uint8_t hb[mold::kHdr];
    mold::put_header(hb, session, seq, count);
    if (send(fd, hb, sizeof hb, 0) < 0 && errno != EAGAIN) perror("send");
  };

  uint64_t t0 = now_ns();  // pacing origin
  const uint64_t t_start = t0;
  uint64_t t_end = t_start + uint64_t(secs * 1e9);
  uint64_t paced_msgs = 0, max_lag = 0, last_send = t0;
  double outage_s = 0;

  while (!g_stop.load(std::memory_order_relaxed)) {
    const uint64_t now = now_ns();
    if (now >= t_end) break;
    const double el = double(now - t_start) / 1e9;

    if (!burst_done && el >= burst_at) {
      burst_done = true;
      burst_left = burst_pkts;
      g_ev.emit("inject_burst_loss", seq, burst_pkts);
    }
    if (stall.due(el)) {
      // Feed stall: the publisher goes silent. No data and no heartbeats.
      g_ev.emit("inject_stall", seq, uint64_t(stall_ms));
      const uint64_t dur = uint64_t(stall_ms * 1e6);
      sleep_ns(dur);
      const uint64_t after = now_ns();
      t0 += after - now;  // resume at the configured rate; do not burst to catch up
      t_end += after - now;
      outage_s += double(after - now) / 1e9;
      g_ev.emit("stall_end", seq, 0);
      stall.fired(double(after - t_start) / 1e9);
      last_send = after;
      continue;
    }
    if (reset.due(el)) {
      // Publisher restart: the process dies mid-stream and comes back as a new
      // session whose sequence numbers start again at 1 over an empty book.
      g_ev.emit("inject_session_reset", seq, uint64_t(reset_gap_ms));
      g_epoch.fetch_add(1, std::memory_order_release);  // odd: down
      have_held = false;
      sleep_ns(uint64_t(reset_gap_ms * 1e6));
      total_msgs += seq - 1;
      ++session_no;
      mold::make_session(session, session_no);
      idx = 0;  // the cycle starts from an empty book
      seq = 1;
      g_session_no.store(session_no, std::memory_order_release);
      g_seq_base.store(0, std::memory_order_release);
      g_next_seq.store(1, std::memory_order_release);
      g_epoch.fetch_add(1, std::memory_order_release);  // even: up
      const uint64_t after = now_ns();
      t0 = after;
      paced_msgs = 0;
      t_end += after - now;
      outage_s += double(after - now) / 1e9;
      g_ev.emit("session_restarted", 1, session_no);
      reset.fired(double(after - t_start) / 1e9);
      last_send = after;
      continue;
    }

    if (stamp) tod = wall_ns_of_day();
    uint64_t batch_msgs = 0;
    for (unsigned b = 0; b < B; ++b) {
      const size_t pk = idx;
      if (++idx == npk) idx = 0;
      ++k;
      const uint64_t pseq = seq;
      const uint32_t cnt = cy.pkts[pk].count;
      seq += cnt;
      batch_msgs += cnt;
      if (burst_left) { --burst_left; ++dropped; continue; }
      if (drop_every && k % drop_every == 0) {
        ++dropped;
        g_ev.emit("inject_loss", pseq, cnt);
        continue;
      }
      if (swap_every && k % swap_every == 0 && !have_held) {  // hold this one back and send it after the next
        have_held = true;
        held_pkt = pk;
        held_seq = pseq;
        ++swaps;
        g_ev.emit("inject_reorder", pseq, cnt);
        continue;
      }
      push(pk, pseq);
      if (have_held) { push(held_pkt, held_seq); have_held = false; }
      if (dup_every && k % dup_every == 0) { push(pk, pseq); ++dups; }
    }
    flush();
    paced_msgs += batch_msgs;
    g_next_seq.store(seq, std::memory_order_release);
    last_send = now;

    if (rate > 0) {
      // Pace on message count against an absolute schedule, spinning. The
      // sender never waits for the receiver, so a slow handler shows up as
      // drops and gaps, not as a quietly lower offered rate.
      const uint64_t due = t0 + uint64_t(double(paced_msgs) * 1e9 / rate);
      uint64_t t = now_ns();
      if (t > due && t - due > max_lag) max_lag = t - due;
      while (t < due) {
        if (t - last_send > 250'000'000ull) {  // idle line: heartbeat
          send_control(mold::kHeartbeat);
          ++heartbeats;
          last_send = t;
        }
        spin_wait();
        t = now_ns();
      }
    }
  }
  if (have_held) { push(held_pkt, held_seq); flush(); }
  const double el = double(now_ns() - t_start) / 1e9 - outage_s;
  total_msgs += seq - 1;

  // Heartbeats carry the next sequence number, so a receiver that lost the
  // final packets finds out. Then end of session.
  for (int i = 0; i < 20 && !g_stop.load(); ++i) {
    send_control(mold::kHeartbeat);
    ++heartbeats;
    usleep(50'000);
  }
  for (int i = 0; i < 5; ++i) {
    send_control(mold::kEndOfSession);
    usleep(20'000);
  }
  g_stop.store(true);
  rr.join();
  snap.join();

  std::printf("sim: sent %llu msgs in %llu packets over %.2f s = %.2f M msg/s, %.0f k pkt/s, %.2f Gbit/s payload; "
              "dropped at source %llu, swapped %llu, duplicated %llu pkts; max lag behind schedule %.0f us\n",
              (unsigned long long)total_msgs, (unsigned long long)sent_pkts, el, double(total_msgs) / el / 1e6,
              double(sent_pkts) / el / 1e3, double(sent_bytes) * 8 / el / 1e9, (unsigned long long)dropped,
              (unsigned long long)swaps, (unsigned long long)dups, double(max_lag) / 1e3);
  if (json_path) {
    if (FILE* f = std::fopen(json_path, "w")) {
      std::fprintf(f,
                   "{\"offered_rate\":%.0f,\"msgs\":%llu,\"packets\":%llu,\"secs\":%.3f,\"rate\":%.0f,\"pkt_rate\":%.0f,"
                   "\"gbps\":%.4f,\"dropped_at_source\":%llu,\"swapped\":%llu,\"duplicated\":%llu,\"max_lag_us\":%.1f,"
                   "\"msgs_per_pkt\":%.2f,\"batch\":%u}\n",
                   rate, (unsigned long long)total_msgs, (unsigned long long)sent_pkts, el, double(total_msgs) / el,
                   double(sent_pkts) / el, double(sent_bytes) * 8 / el / 1e9, (unsigned long long)dropped,
                   (unsigned long long)swaps, (unsigned long long)dups, double(max_lag) / 1e3,
                   double(cy.msgs) / double(cy.pkts.size()), B);
      std::fclose(f);
    }
  }
  return 0;
}
