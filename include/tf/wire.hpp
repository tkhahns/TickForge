// Wire formats: MoldUDP64 framing around ITCH 5.0 order messages. Big-endian.
//
// Fields are read in place with memcpy + byte swap. That compiles to a single
// load (movbe, or mov + bswap), and unlike a packed-struct cast it is legal at
// any alignment, so the decoder can point straight into a receive buffer.
#pragma once
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>

namespace tf {

inline uint16_t be16(const uint8_t* p) noexcept { uint16_t v; std::memcpy(&v, p, 2); return __builtin_bswap16(v); }
inline uint32_t be32(const uint8_t* p) noexcept { uint32_t v; std::memcpy(&v, p, 4); return __builtin_bswap32(v); }
inline uint64_t be64(const uint8_t* p) noexcept { uint64_t v; std::memcpy(&v, p, 8); return __builtin_bswap64(v); }
inline uint64_t be48(const uint8_t* p) noexcept { return (uint64_t(be16(p)) << 32) | be32(p + 2); }
inline void put16(uint8_t* p, uint16_t v) noexcept { v = __builtin_bswap16(v); std::memcpy(p, &v, 2); }
inline void put32(uint8_t* p, uint32_t v) noexcept { v = __builtin_bswap32(v); std::memcpy(p, &v, 4); }
inline void put64(uint8_t* p, uint64_t v) noexcept { v = __builtin_bswap64(v); std::memcpy(p, &v, 8); }
inline void put48(uint8_t* p, uint64_t v) noexcept { put16(p, uint16_t(v >> 32)); put32(p + 2, uint32_t(v)); }

// ---- MoldUDP64 -------------------------------------------------------------
//   [0,10)   session (ASCII)
//   [10,18)  sequence number of the first message in the packet
//   [18,20)  message count; 0 = heartbeat, 0xFFFF = end of session
//   then `count` blocks of [length:2][message:length]
// A heartbeat carries the NEXT sequence number the publisher will use. A
// re-request is the same 20 bytes sent unicast: session, first wanted sequence
// number, how many messages.
namespace mold {
constexpr size_t kHdr = 20;
constexpr size_t kSession = 10;
constexpr size_t oSeq = 10;
constexpr size_t oCount = 18;
constexpr uint16_t kHeartbeat = 0;
constexpr uint16_t kEndOfSession = 0xFFFF;
constexpr size_t kMaxDatagram = 1400;  // UDP payload budget: fits a 1500-byte MTU with room to spare

inline uint64_t seq(const uint8_t* pkt) noexcept { return be64(pkt + oSeq); }
inline uint16_t count(const uint8_t* pkt) noexcept { return be16(pkt + oCount); }
// How many sequence numbers the packet consumes (heartbeat and end-of-session consume none).
inline uint32_t msgs(const uint8_t* pkt) noexcept {
  const uint16_t c = count(pkt);
  return c == kEndOfSession ? 0u : c;
}
inline void put_header(uint8_t* pkt, const uint8_t* session10, uint64_t first_seq, uint16_t n) noexcept {
  std::memcpy(pkt, session10, kSession);
  put64(pkt + oSeq, first_seq);
  put16(pkt + oCount, n);
}
inline void make_session(uint8_t* out10, uint32_t number) noexcept {
  char tmp[16];
  std::snprintf(tmp, sizeof tmp, "TF%08u", number % 100000000u);
  std::memcpy(out10, tmp, kSession);
}
}  // namespace mold

// ---- ITCH 5.0 order messages ------------------------------------------------
// Common prefix: type 1, stock locate 2, tracking number 2, timestamp 6 (ns
// since midnight), and for every order message the order reference 8.
namespace itch {
constexpr size_t oType = 0, oLocate = 1, oTracking = 3, oTs = 5, oRef = 11;
constexpr size_t kPrefix = 11;  // bytes before the order reference
// 'A' add order (36): side 19, shares 20, stock 24, price 32
constexpr size_t kAddLen = 36, oAddSide = 19, oAddShares = 20, oAddStock = 24, oAddPrice = 32;
// 'E' order executed (31): executed shares 19, match number 23
constexpr size_t kExecLen = 31, oShares = 19, oExecMatch = 23;
// 'X' order cancel (23): cancelled shares 19
constexpr size_t kCancelLen = 23;
// 'D' order delete (19)
constexpr size_t kDeleteLen = 19;
// 'U' order replace (35): new reference 19, shares 27, price 31
constexpr size_t kReplaceLen = 35, oReplNewRef = 19, oReplShares = 27, oReplPrice = 31;
// 'k' book checksum (19): TickForge extension, not part of ITCH. The publisher
// states the checksum of one symbol's L2 book as of this point in the stream,
// in the slot where an order message carries its reference.
constexpr uint8_t kChecksum = 'k';
constexpr size_t kChecksumLen = 19, oChecksum = 11;

// Shortest valid length for a type the book handles; 0 for a type it ignores.
constexpr uint8_t min_len(uint8_t type) noexcept {
  switch (type) {
    case 'A': return 36;
    case 'F': return 40;  // add with MPID: same leading fields as 'A'
    case 'E': return 31;
    case 'C': return 36;  // executed with price: same leading fields as 'E'
    case 'X': return 23;
    case 'D': return 19;
    case 'U': return 35;
    case 'k': return 19;
    default:  return 0;
  }
}

inline void enc_prefix(uint8_t* m, uint8_t type, uint16_t locate, uint64_t ts_ns) noexcept {
  m[oType] = type;
  put16(m + oLocate, locate);
  put16(m + oTracking, 0);
  put48(m + oTs, ts_ns);
}
inline size_t enc_add(uint8_t* m, uint16_t locate, uint64_t ts, uint64_t ref, bool bid, uint32_t shares,
                      const char* stock8, uint32_t price) noexcept {
  enc_prefix(m, 'A', locate, ts);
  put64(m + oRef, ref);
  m[oAddSide] = bid ? 'B' : 'S';
  put32(m + oAddShares, shares);
  std::memcpy(m + oAddStock, stock8, 8);
  put32(m + oAddPrice, price);
  return kAddLen;
}
inline size_t enc_exec(uint8_t* m, uint16_t locate, uint64_t ts, uint64_t ref, uint32_t shares, uint64_t match) noexcept {
  enc_prefix(m, 'E', locate, ts);
  put64(m + oRef, ref);
  put32(m + oShares, shares);
  put64(m + oExecMatch, match);
  return kExecLen;
}
inline size_t enc_cancel(uint8_t* m, uint16_t locate, uint64_t ts, uint64_t ref, uint32_t shares) noexcept {
  enc_prefix(m, 'X', locate, ts);
  put64(m + oRef, ref);
  put32(m + oShares, shares);
  return kCancelLen;
}
inline size_t enc_delete(uint8_t* m, uint16_t locate, uint64_t ts, uint64_t ref) noexcept {
  enc_prefix(m, 'D', locate, ts);
  put64(m + oRef, ref);
  return kDeleteLen;
}
inline size_t enc_replace(uint8_t* m, uint16_t locate, uint64_t ts, uint64_t old_ref, uint64_t new_ref, uint32_t shares,
                          uint32_t price) noexcept {
  enc_prefix(m, 'U', locate, ts);
  put64(m + oRef, old_ref);
  put64(m + oReplNewRef, new_ref);
  put32(m + oReplShares, shares);
  put32(m + oReplPrice, price);
  return kReplaceLen;
}
inline size_t enc_checksum(uint8_t* m, uint16_t locate, uint64_t ts, uint64_t checksum) noexcept {
  enc_prefix(m, kChecksum, locate, ts);
  put64(m + oChecksum, checksum);
  return kChecksumLen;
}

// Stock symbol for a locate code: "TF000042", 8 bytes, no terminator.
inline void stock_name(uint16_t locate, char* out8) noexcept {
  char tmp[16];
  std::snprintf(tmp, sizeof tmp, "TF%06u", unsigned(locate));
  std::memcpy(out8, tmp, 8);
}

// Fully decoded message, for tests and tools. The hot path never builds one.
struct Msg {
  uint8_t type = 0;
  uint8_t side = 0;  // 'B' or 'S', add only
  uint16_t locate = 0;
  uint32_t shares = 0;
  uint32_t price = 0;
  uint64_t ts = 0;
  uint64_t ref = 0;      // order reference, or the checksum for 'k'
  uint64_t new_ref = 0;  // replace only
  uint64_t match = 0;    // execute only
};
inline bool decode(const uint8_t* m, size_t len, Msg& o) noexcept {
  if (len < 1) return false;
  const uint8_t need = min_len(m[0]);
  if (need == 0 || len < need) return false;
  o = Msg{};
  o.type = m[oType];
  o.locate = be16(m + oLocate);
  o.ts = be48(m + oTs);
  o.ref = be64(m + oRef);
  switch (o.type) {
    case 'A': case 'F':
      o.side = m[oAddSide];
      o.shares = be32(m + oAddShares);
      o.price = be32(m + oAddPrice);
      break;
    case 'E': case 'C':
      o.shares = be32(m + oShares);
      o.match = be64(m + oExecMatch);
      break;
    case 'X':
      o.shares = be32(m + oShares);
      break;
    case 'U':
      o.new_ref = be64(m + oReplNewRef);
      o.shares = be32(m + oReplShares);
      o.price = be32(m + oReplPrice);
      break;
    default:
      break;
  }
  return true;
}
}  // namespace itch

// Order-independent hash of one price level. A book checksum is the wrapping
// sum of this over every non-empty level of a symbol, so the publisher and the
// handler can each compute it from whatever structure they keep.
inline uint64_t level_hash(uint32_t price, uint32_t side /*0 bid, 1 ask*/, uint32_t qty) noexcept {
  uint64_t x = ((uint64_t(price) << 1) | side) * 0x9E3779B97F4A7C15ull + qty;
  x ^= x >> 32;
  x *= 0xD6E8FEB86659FD93ull;
  x ^= x >> 32;
  return x;
}

}  // namespace tf
