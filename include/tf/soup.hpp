// SoupBinTCP session layer: the TCP transport under Nasdaq OUCH.
//
// The opposite design to the feed. The feed is stateless and lossy and
// recovers by re-request; this is stateful, acknowledged and replayable.
//
// Every packet is [length:2 big-endian][type:1][payload], where length counts
// the type byte and the payload. TCP has no message boundaries, so a Framer
// reassembles packets from the byte stream.
//
//   'L' client->server  login: username 6, password 10, session 10, sequence 20 (ASCII)
//   'A' server->client  login accepted: session 10, next sequence number 20
//   'J' server->client  login rejected: reason 1
//   'S' server->client  sequenced data, numbered implicitly by counting
//   'U' client->server  unsequenced data (orders)
//   'H' / 'R'           server / client heartbeat
//   'Z' server->client  end of session
#pragma once
#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <memory>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>
#include "wire.hpp"

namespace tf::soup {

constexpr uint64_t kMs = 1'000'000ull;

// Reassembles packets from a byte stream. feed() bytes as they arrive, then
// call next() until it returns false. A payload pointer stays valid until the
// following feed().
class Framer {
 public:
  void feed(const uint8_t* p, size_t n) {
    if (rd_ == buf_.size()) { buf_.clear(); rd_ = 0; }
    else if (rd_ > (64u << 10)) { buf_.erase(buf_.begin(), buf_.begin() + long(rd_)); rd_ = 0; }
    buf_.insert(buf_.end(), p, p + n);
  }
  bool next(uint8_t& type, const uint8_t*& payload, size_t& len) noexcept {
    if (buf_.size() - rd_ < 2) return false;
    const size_t l = be16(buf_.data() + rd_);
    if (l == 0) { bad_ = true; return false; }  // a packet always has a type byte
    if (buf_.size() - rd_ < 2 + l) return false;
    type = buf_[rd_ + 2];
    payload = buf_.data() + rd_ + 3;
    len = l - 1;
    rd_ += 2 + l;
    return true;
  }
  bool bad() const noexcept { return bad_; }
  void reset() noexcept { buf_.clear(); rd_ = 0; bad_ = false; }

 private:
  std::vector<uint8_t> buf_;
  size_t rd_ = 0;
  bool bad_ = false;
};

inline void append_packet(std::vector<uint8_t>& out, uint8_t type, const uint8_t* payload, size_t len) {
  uint8_t h[3];
  put16(h, uint16_t(len + 1));
  h[2] = type;
  out.insert(out.end(), h, h + 3);
  if (len) out.insert(out.end(), payload, payload + len);
}

inline bool set_nonblock(int fd) noexcept { return fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK) == 0; }

// ---------------------------------------------------------------------------
// Client: Down -> Connecting -> LoginSent -> Up, driven by a non-blocking
// step(now) from the owner's event loop.
//
//   - TCP_NODELAY: an order must not wait for Nagle.
//   - Sequenced messages are counted as they arrive. On reconnect the client
//     logs in with that count plus one and the server replays from there.
//   - A heartbeat goes out after `hb_send_ns` without sending; the link is
//     declared dead after `hb_timeout_ns` without receiving anything.
//   - After a drop it retries at once, then backs off from `backoff_min_ns` to
//     `backoff_max_ns` while logins keep failing.
//
// App:
//   void on_up(uint64_t next_seq);                      // logged in (again)
//   void on_down(const char* reason);
//   void on_sequenced(const uint8_t* p, size_t len);    // exactly once, in order
// ---------------------------------------------------------------------------
struct ClientConfig {
  std::string host = "127.0.0.1";
  int port = 31001;
  std::string user = "TFORGE", pass = "secret";
  uint64_t hb_send_ns = 250 * kMs;
  uint64_t hb_timeout_ns = 1000 * kMs;
  uint64_t backoff_min_ns = 50 * kMs;
  uint64_t backoff_max_ns = 1000 * kMs;
};

enum class State { Down, Connecting, LoginSent, Up };

template <class App>
class Client {
 public:
  Client(App& app, ClientConfig cfg) : app_(app), cfg_(std::move(cfg)), backoff_(cfg_.backoff_min_ns) {}
  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;
  ~Client() { close_fd(); }

  State state() const noexcept { return state_; }
  bool up() const noexcept { return state_ == State::Up; }
  uint64_t next_seq() const noexcept { return seq_count_ + 1; }
  uint64_t logins() const noexcept { return logins_; }
  uint64_t drops() const noexcept { return drops_; }

  void step(uint64_t now) {
    switch (state_) {
      case State::Down:
        if (now >= next_attempt_) start_connect(now);
        break;
      case State::Connecting: {
        pollfd p{fd_, POLLOUT, 0};
        if (::poll(&p, 1, 0) > 0) {
          int err = 0;
          socklen_t l = sizeof err;
          getsockopt(fd_, SOL_SOCKET, SO_ERROR, &err, &l);
          if (err || (p.revents & (POLLERR | POLLHUP))) { drop(now, "connect failed"); break; }
          send_login(now);
        } else if (now - t_state_ >= cfg_.hb_timeout_ns) {
          drop(now, "connect timeout");
        }
        break;
      }
      case State::LoginSent:
      case State::Up:
        if (!pump_rx(now)) break;
        flush_tx(now);
        if (state_ == State::Up && now - last_tx_ >= cfg_.hb_send_ns) {
          append_packet(tx_, 'R', nullptr, 0);
          flush_tx(now);
        }
        if (now - last_rx_ >= cfg_.hb_timeout_ns)
          drop(now, state_ == State::Up ? "heartbeat timeout" : "login timeout");
        break;
    }
  }

  // Queue one unsequenced packet. Only valid while Up.
  bool send(const uint8_t* payload, size_t len, uint64_t now) {
    if (state_ != State::Up) return false;
    append_packet(tx_, 'U', payload, len);
    flush_tx(now);
    return true;
  }

 private:
  void close_fd() noexcept {
    if (fd_ >= 0) { ::close(fd_); fd_ = -1; }
  }

  void start_connect(uint64_t now) {
    fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (fd_ < 0) { next_attempt_ = now + backoff_; return; }
    int one = 1;
    setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(uint16_t(cfg_.port));
    a.sin_addr.s_addr = inet_addr(cfg_.host.c_str());
    state_ = State::Connecting;
    t_state_ = now;
    fr_.reset();
    tx_.clear();
    tx_off_ = 0;
    if (::connect(fd_, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0) send_login(now);
    else if (errno != EINPROGRESS) drop(now, "connect failed");
  }

  void send_login(uint64_t now) {
    char p[64];
    // Alphanumeric fields are left-justified and space-padded; the sequence
    // number is right-justified. Blank session means "the current one".
    const int n = std::snprintf(p, sizeof p, "%-6.6s%-10.10s%-10.10s%20llu", cfg_.user.c_str(), cfg_.pass.c_str(),
                                session_.c_str(), (unsigned long long)next_seq());
    append_packet(tx_, 'L', reinterpret_cast<const uint8_t*>(p), size_t(n));
    state_ = State::LoginSent;
    t_state_ = last_rx_ = last_tx_ = now;
    flush_tx(now);
  }

  // Returns false if the connection was dropped while reading.
  bool pump_rx(uint64_t now) {
    uint8_t buf[16384];
    for (;;) {
      const ssize_t n = ::recv(fd_, buf, sizeof buf, 0);
      if (n > 0) {
        last_rx_ = now;
        fr_.feed(buf, size_t(n));
        uint8_t type;
        const uint8_t* payload;
        size_t len;
        while (state_ != State::Down && fr_.next(type, payload, len)) {
          switch (type) {
            case 'A':
              if (len >= 10) session_.assign(reinterpret_cast<const char*>(payload), 10);
              state_ = State::Up;
              backoff_ = cfg_.backoff_min_ns;
              ++logins_;
              app_.on_up(next_seq());
              break;
            case 'J': drop(now, "login rejected"); break;
            case 'S': ++seq_count_; app_.on_sequenced(payload, len); break;
            case 'Z': drop(now, "end of session"); break;
            default: break;  // 'H' server heartbeat, '+' debug: receiving them is all that matters
          }
        }
        if (state_ == State::Down) return false;
        if (fr_.bad()) { drop(now, "protocol error"); return false; }
        if (size_t(n) < sizeof buf) return true;
      } else if (n == 0) {
        drop(now, "peer closed");
        return false;
      } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
        return true;
      } else if (errno != EINTR) {
        drop(now, errno == ECONNRESET ? "connection reset" : "recv error");
        return false;
      }
    }
  }

  void flush_tx(uint64_t now) noexcept {
    while (fd_ >= 0 && tx_off_ < tx_.size()) {
      const ssize_t n = ::send(fd_, tx_.data() + tx_off_, tx_.size() - tx_off_, MSG_NOSIGNAL | MSG_DONTWAIT);
      if (n > 0) { tx_off_ += size_t(n); last_tx_ = now; }
      else if (n < 0 && errno == EINTR) continue;
      else break;  // would block, or broken: the read side will notice a dead socket
    }
    if (tx_off_ == tx_.size()) { tx_.clear(); tx_off_ = 0; }
  }

  void drop(uint64_t now, const char* reason) {
    const bool was_up = state_ == State::Up;
    close_fd();
    state_ = State::Down;
    fr_.reset();
    tx_.clear();
    tx_off_ = 0;
    ++drops_;
    if (was_up) {
      next_attempt_ = now;  // an established session dropped: retry at once
      backoff_ = cfg_.backoff_min_ns;
    } else {
      next_attempt_ = now + backoff_;  // logins keep failing: back off
      backoff_ = backoff_ * 2 > cfg_.backoff_max_ns ? cfg_.backoff_max_ns : backoff_ * 2;
    }
    app_.on_down(reason);
  }

  App& app_;
  const ClientConfig cfg_;
  State state_ = State::Down;
  int fd_ = -1;
  Framer fr_;
  std::vector<uint8_t> tx_;
  size_t tx_off_ = 0;
  std::string session_ = "          ";
  uint64_t seq_count_ = 0;  // sequenced messages received so far, across reconnects
  uint64_t last_rx_ = 0, last_tx_ = 0, t_state_ = 0, next_attempt_ = 0, backoff_;
  uint64_t logins_ = 0, drops_ = 0;
};

// ---------------------------------------------------------------------------
// Server: the exchange side, for tests. One poll() loop, any number of
// connections, one sequenced stream that every login replays from the
// sequence number it asks for.
//
// App:
//   void on_unsequenced(const uint8_t* p, size_t len, Server& srv);   // may call srv.publish()
// ---------------------------------------------------------------------------
struct ServerConfig {
  std::string host = "127.0.0.1";
  int port = 31001;  // 0 = any free port
  std::string user = "TFORGE", pass = "secret";
  std::string session = "TFGW000001";
  uint64_t hb_send_ns = 250 * kMs;
  uint64_t client_timeout_ns = 1000 * kMs;
};

template <class App>
class Server {
 public:
  Server(App& app, ServerConfig cfg) : app_(app), cfg_(std::move(cfg)) {}
  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;
  ~Server() {
    for (auto& c : conns_) ::close(c->fd);
    if (lfd_ >= 0) ::close(lfd_);
  }

  bool listen() {
    lfd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (lfd_ < 0) return false;
    int one = 1;
    setsockopt(lfd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(uint16_t(cfg_.port));
    a.sin_addr.s_addr = inet_addr(cfg_.host.c_str());
    if (::bind(lfd_, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) return false;
    if (::listen(lfd_, 16) < 0) return false;
    socklen_t l = sizeof a;
    getsockname(lfd_, reinterpret_cast<sockaddr*>(&a), &l);
    port_ = ntohs(a.sin_port);
    return true;
  }
  int port() const noexcept { return port_; }
  uint64_t sequenced() const noexcept { return log_off_.size(); }
  size_t connections() const noexcept { return conns_.size(); }

  // Append one message to the sequenced stream. Every logged-in connection
  // gets it on this or the next poll().
  void publish(const uint8_t* p, size_t len) {
    log_off_.push_back(log_.size());
    log_len_.push_back(uint32_t(len));
    log_.insert(log_.end(), p, p + len);
  }

  // One turn of the event loop: wait up to `timeout_ms` for input, then
  // accept, read, deliver sequenced data, send heartbeats, expire the silent.
  // Input is read before timeouts are checked, so a server that was itself
  // stalled does not blame its clients for the silence.
  void poll(uint64_t now, int timeout_ms) {
    pfds_.clear();
    pfds_.push_back(pollfd{lfd_, POLLIN, 0});
    for (auto& c : conns_) pfds_.push_back(pollfd{c->fd, POLLIN, 0});
    ::poll(pfds_.data(), pfds_.size(), timeout_ms);

    for (;;) {
      const int fd = ::accept4(lfd_, nullptr, nullptr, SOCK_NONBLOCK);
      if (fd < 0) break;
      int one = 1;
      setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
      auto c = std::make_unique<Conn>();
      c->fd = fd;
      c->last_rx = c->last_tx = now;
      conns_.push_back(std::move(c));
    }
    for (auto& c : conns_) read_conn(*c, now);
    for (auto& c : conns_) {
      if (c->dead) continue;
      if (c->logged_in) {
        while (c->next_send < log_off_.size()) {
          append_packet(c->tx, 'S', log_.data() + log_off_[c->next_send], log_len_[c->next_send]);
          ++c->next_send;
        }
        if (c->tx.empty() && now - c->last_tx >= cfg_.hb_send_ns) append_packet(c->tx, 'H', nullptr, 0);
      }
      flush(*c, now);
      if (now - c->last_rx >= cfg_.client_timeout_ns) c->dead = true;  // silent client
    }
    reap();
  }

  // Fault injection: reset every connection (RST, not FIN), as a crashed
  // gateway process would.
  void kill_clients() {
    for (auto& c : conns_) {
      linger lg{1, 0};
      setsockopt(c->fd, SOL_SOCKET, SO_LINGER, &lg, sizeof lg);
      c->dead = true;
    }
    reap();
  }

 private:
  struct Conn {
    int fd = -1;
    Framer fr;
    std::vector<uint8_t> tx;
    size_t tx_off = 0;
    bool logged_in = false, dead = false;
    uint64_t next_send = 0;  // index into the sequenced log
    uint64_t last_rx = 0, last_tx = 0;
  };

  void read_conn(Conn& c, uint64_t now) {
    uint8_t buf[16384];
    for (;;) {
      const ssize_t n = ::recv(c.fd, buf, sizeof buf, 0);
      if (n > 0) {
        c.last_rx = now;
        c.fr.feed(buf, size_t(n));
        uint8_t type;
        const uint8_t* payload;
        size_t len;
        while (c.fr.next(type, payload, len)) {
          if (type == 'L') on_login(c, payload, len);
          else if (type == 'U' && c.logged_in) app_.on_unsequenced(payload, len, *this);
          else if (type == 'O') { c.dead = true; }  // logout request
          // 'R' client heartbeat: receiving it is all that matters
        }
        if (c.fr.bad()) c.dead = true;
        if (size_t(n) < sizeof buf) return;
      } else if (n == 0) {
        c.dead = true;  // peer closed
        return;
      } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
        return;
      } else if (errno != EINTR) {
        c.dead = true;
        return;
      }
    }
  }

  void on_login(Conn& c, const uint8_t* p, size_t len) {
    auto field = [&](size_t off, size_t n) {
      std::string s(reinterpret_cast<const char*>(p) + off, n);
      const size_t a = s.find_first_not_of(' ');
      if (a == std::string::npos) return std::string();
      return s.substr(a, s.find_last_not_of(' ') - a + 1);
    };
    uint8_t reason = 0;
    uint64_t req = 0;
    if (len < 46) reason = 'A';
    else {
      if (field(0, 6) != cfg_.user || field(6, 10) != cfg_.pass) reason = 'A';  // not authorised
      const std::string sess = field(16, 10);
      if (!reason && !sess.empty() && sess != cfg_.session) reason = 'S';       // session not available
      req = std::strtoull(field(26, 20).c_str(), nullptr, 10);
      if (!reason && req > log_off_.size() + 1) reason = 'S';
    }
    if (reason) {
      append_packet(c.tx, 'J', &reason, 1);
      return;
    }
    // Sequence 0 means "from now"; anything else replays from that message on.
    c.next_send = req ? req - 1 : log_off_.size();
    c.logged_in = true;
    char a[40];
    const int n = std::snprintf(a, sizeof a, "%-10.10s%20llu", cfg_.session.c_str(), (unsigned long long)(c.next_send + 1));
    append_packet(c.tx, 'A', reinterpret_cast<const uint8_t*>(a), size_t(n));
  }

  void flush(Conn& c, uint64_t now) noexcept {
    while (c.tx_off < c.tx.size()) {
      const ssize_t n = ::send(c.fd, c.tx.data() + c.tx_off, c.tx.size() - c.tx_off, MSG_NOSIGNAL | MSG_DONTWAIT);
      if (n > 0) { c.tx_off += size_t(n); c.last_tx = now; }
      else if (n < 0 && errno == EINTR) continue;
      else {
        if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) c.dead = true;
        break;
      }
    }
    if (c.tx_off == c.tx.size()) { c.tx.clear(); c.tx_off = 0; }
  }

  void reap() {
    for (size_t i = 0; i < conns_.size();) {
      if (conns_[i]->dead) {
        ::close(conns_[i]->fd);
        conns_[i] = std::move(conns_.back());
        conns_.pop_back();
      } else {
        ++i;
      }
    }
  }

  App& app_;
  const ServerConfig cfg_;
  int lfd_ = -1, port_ = 0;
  std::vector<std::unique_ptr<Conn>> conns_;
  std::vector<pollfd> pfds_;
  std::vector<uint8_t> log_;       // sequenced messages, concatenated
  std::vector<size_t> log_off_;
  std::vector<uint32_t> log_len_;
};

}  // namespace tf::soup
