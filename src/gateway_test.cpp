// Step 6 gate: the order-entry session layer under a kill and a freeze.
//
// A SoupBinTCP server (the exchange) runs on one thread and a client (the
// gateway) on another, over loopback TCP. Orders flow continuously while the
// server injects two kinds of fault:
//
//   kill    the server resets every connection (RST). The socket reports it at
//           once: recv fails, the client reconnects and logs in again.
//   hang    the server stops for --hang-ms with its sockets open. The kernel
//           still acks, so nothing fails. Only the heartbeat timeout sees it.
//
// Exactly-once: every order carries a client token and is kept until its ack
// arrives. After each login the client resends everything unacked with the
// same tokens; the server remembers tokens and ignores repeats; and the
// sequenced replay delivers any ack that was in flight when the link died.
// The test passes only if every order was accepted exactly once and acked
// exactly once.
//
//   gateway_test [--orders 10000] [--rate 4000] [--kill-trials 1] [--hang-trials 1]
//                [--hang-ms 1500] [--fault-gap-ms 700] [--port 0] [--events FILE] [--quiet]
//
//   --orders is a minimum: orders keep flowing at --rate until every fault has
//   been injected and recovered from, so each fault lands on a busy session.
//
// Events (JSON lines, for tools/fault_report.py):
//   gwsim:   inject_gw_kill, inject_gw_hang, gw_hang_end
//   gateway: gw_down (with the reason), gw_up
#include <atomic>
#include <cstdio>
#include <map>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "tf/args.hpp"
#include "tf/clock.hpp"
#include "tf/events.hpp"
#include "tf/mem.hpp"
#include "tf/soup.hpp"

using namespace tf;

namespace {

constexpr size_t kOrderLen = 20;  // stand-in order: 'O' | token 8 | locate 2 | side 1 | shares 4 | price 4
constexpr size_t kAckLen = 9;     // 'A' | token 8

// ---- exchange side ----
struct Exchange {
  std::unordered_map<uint64_t, uint32_t> seen;  // token -> times received
  uint64_t accepted = 0, repeats_ignored = 0;

  template <class Srv>
  void on_unsequenced(const uint8_t* p, size_t len, Srv& srv) {
    if (len < kOrderLen || p[0] != 'O') return;
    const uint64_t token = be64(p + 1);
    if (++seen[token] > 1) { ++repeats_ignored; return; }  // a resend of something already accepted
    ++accepted;
    uint8_t ack[kAckLen];
    ack[0] = 'A';
    put64(ack + 1, token);
    srv.publish(ack, sizeof ack);
  }
};

// ---- gateway side ----
struct Trader {
  soup::Client<Trader>* gw = nullptr;
  EventLog* ev = nullptr;
  std::map<uint64_t, std::vector<uint8_t>> unacked;  // token -> order bytes, kept until acked
  std::unordered_set<uint64_t> acked;
  uint64_t acks = 0, duplicate_acks = 0, unknown_acks = 0, resent = 0, last_token_acked = 0, out_of_order = 0;
  uint64_t ups = 0, downs = 0;

  void on_up(uint64_t next_seq) {  // logged in again: resend everything still unacked, same tokens
    ++ups;
    ev->emit("gw_up", next_seq, unacked.size());
    const uint64_t now = now_ns();
    for (auto& [token, bytes] : unacked) {
      gw->send(bytes.data(), bytes.size(), now);
      ++resent;
    }
  }
  void on_down(const char* reason) {
    ++downs;
    ev->emit("gw_down", gw->next_seq(), unacked.size(), reason);
  }
  void on_sequenced(const uint8_t* p, size_t len) {  // exactly once, in order
    if (len < kAckLen || p[0] != 'A') return;
    const uint64_t token = be64(p + 1);
    ++acks;
    if (!acked.insert(token).second) ++duplicate_acks;
    if (unacked.erase(token) == 0) ++unknown_acks;
    if (token < last_token_acked) ++out_of_order;
    last_token_acked = token;
  }
};

}  // namespace

int main(int argc, char** argv) {
  const uint64_t orders = uint64_t(argi(argc, argv, "--orders", 10'000));
  const double rate = argf(argc, argv, "--rate", 4000);
  const int kill_trials = int(argi(argc, argv, "--kill-trials", 1));
  const int hang_trials = int(argi(argc, argv, "--hang-trials", 1));
  const uint64_t hang_ns = uint64_t(argf(argc, argv, "--hang-ms", 1500) * 1e6);
  const uint64_t gap_ns = uint64_t(argf(argc, argv, "--fault-gap-ms", 700) * 1e6);
  const bool quiet = flag(argc, argv, "--quiet");
  EventLog ev_sim, ev_gw;
  const char* ev_path = arg(argc, argv, "--events", nullptr);
  if (!ev_sim.open(ev_path, "gwsim") || !ev_gw.open(ev_path, "gateway")) { perror("--events"); return 1; }

  Exchange exch;
  soup::ServerConfig sc;
  sc.port = int(argi(argc, argv, "--port", 0));
  soup::Server<Exchange> srv(exch, sc);
  if (!srv.listen()) { perror("listen"); return 1; }

  // Server thread: the event loop, plus fault injection on request.
  std::atomic<bool> stop{false};
  std::atomic<int> cmd{0};  // 1 = kill, 2 = hang; cleared when the fault has been injected (and, for a hang, has ended)
  std::thread st([&] {
    name_thread("tf-gwsim");
    uint64_t trial = 0;
    while (!stop.load(std::memory_order_acquire)) {
      srv.poll(now_ns(), 1);
      const int c = cmd.load(std::memory_order_acquire);
      if (c == 1) {
        ev_sim.emit("inject_gw_kill", ++trial, 0);
        srv.kill_clients();
        cmd.store(0, std::memory_order_release);
      } else if (c == 2) {
        ev_sim.emit("inject_gw_hang", ++trial, hang_ns / 1'000'000);
        const uint64_t until = now_ns() + hang_ns;  // frozen: no reads, no writes, no heartbeats; sockets stay open
        while (now_ns() < until) usleep(500);
        ev_sim.emit("gw_hang_end", trial, 0);
        cmd.store(0, std::memory_order_release);
      }
    }
    srv.poll(now_ns(), 0);
  });

  Trader trader;
  soup::ClientConfig cc;
  cc.port = srv.port();
  soup::Client<Trader> gw(trader, cc);
  trader.gw = &gw;
  trader.ev = &ev_gw;

  name_thread("tf-gateway");
  const uint64_t t0 = now_ns();
  const uint64_t order_gap = uint64_t(1e9 / rate);
  uint64_t sent = 0, next_order = t0 + 50'000'000ull, next_token = 1;
  int kills_left = kill_trials, hangs_left = hang_trials;
  uint64_t next_fault = t0 + 300'000'000ull;
  bool fault_active = false;
  uint64_t deadline = 0;

  for (;;) {
    const uint64_t now = now_ns();
    gw.step(now);

    // Orders are created on schedule whether or not the link is up. One made
    // while it is down waits in `unacked` and goes out with the next login.
    const bool faults_pending = fault_active || kills_left || hangs_left;
    if (sent >= orders && !faults_pending) next_order = ~0ull;  // enough orders and no faults left: stop creating them
    while (now >= next_order) {
      std::vector<uint8_t> o(kOrderLen);
      o[0] = 'O';
      put64(o.data() + 1, next_token);
      put16(o.data() + 9, uint16_t(next_token % 256));
      o[11] = (next_token & 1) ? 'B' : 'S';
      put32(o.data() + 12, 100);
      put32(o.data() + 16, 1'000'000 + uint32_t(next_token % 1000) * 100);
      auto it = trader.unacked.emplace(next_token, std::move(o)).first;
      gw.send(it->second.data(), it->second.size(), now);
      ++next_token;
      ++sent;
      next_order += order_gap;
    }

    // Fault schedule: kill and hang alternate, each starting `gap` after the
    // session has recovered from the one before.
    if (fault_active) {
      if (cmd.load(std::memory_order_acquire) == 0 && gw.up() && trader.unacked.size() < 64) {
        fault_active = false;
        next_fault = now + gap_ns;
      }
    } else if ((kills_left || hangs_left) && now >= next_fault && gw.up()) {
      const bool do_kill = kills_left && (kills_left >= hangs_left || !hangs_left);
      if (do_kill) { --kills_left; cmd.store(1, std::memory_order_release); }
      else { --hangs_left; cmd.store(2, std::memory_order_release); }
      fault_active = true;
    }

    const bool faults_done = !fault_active && !kills_left && !hangs_left;
    if (sent >= orders && faults_done) {
      if (trader.unacked.empty()) break;
      if (!deadline) deadline = now + 10'000'000'000ull;
      if (now > deadline) break;
    }
    usleep(50);
  }
  const double el = double(now_ns() - t0) / 1e9;
  stop.store(true, std::memory_order_release);
  st.join();

  // `accepted` counts first sightings of a token, so accepted == distinct tokens == orders means exactly once.
  const bool ok = sent >= orders && exch.accepted == sent && exch.seen.size() == sent && trader.acks == sent &&
                  trader.acked.size() == sent && trader.duplicate_acks == 0 && trader.unknown_acks == 0 &&
                  trader.unacked.empty() && trader.out_of_order == 0 && srv.sequenced() == sent &&
                  trader.downs >= uint64_t(kill_trials + hang_trials);
  if (!quiet || !ok) {
    std::printf("orders sent %llu in %.1f s; exchange accepted %llu (distinct tokens %zu), ignored %llu resent repeats\n",
                (unsigned long long)sent, el, (unsigned long long)exch.accepted, exch.seen.size(),
                (unsigned long long)exch.repeats_ignored);
    std::printf("gateway: acks %llu (distinct %zu), duplicate acks %llu, unknown acks %llu, still unacked %zu, resent %llu, "
                "out-of-order acks %llu\n",
                (unsigned long long)trader.acks, trader.acked.size(), (unsigned long long)trader.duplicate_acks,
                (unsigned long long)trader.unknown_acks, trader.unacked.size(), (unsigned long long)trader.resent,
                (unsigned long long)trader.out_of_order);
    std::printf("session: %d kills + %d hangs of %llu ms injected; link went down %llu times, logged in %llu times\n",
                kill_trials, hang_trials, (unsigned long long)(hang_ns / 1'000'000), (unsigned long long)trader.downs,
                (unsigned long long)trader.ups);
  }
  std::printf("gateway_test: %s (every order accepted exactly once and acked exactly once: %llu of %llu)\n",
              ok ? "passed" : "FAILED", (unsigned long long)exch.accepted, (unsigned long long)sent);
  return ok ? 0 : 1;
}
