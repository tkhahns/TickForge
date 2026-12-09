#!/usr/bin/env python3
"""Independent L2 book rebuild in plain Python, diffed against the C++ engine.

usage: verify_book.py <dir>        # <dir> holds packets.bin and book.csv from build/dump_book

Written the slow, obvious way on purpose: dicts, struct.unpack, no tricks, and
no code shared with the C++ side. If this and the optimised engine agree level
for level and on every best bid and ask, the engine is right.

It also recomputes every book checksum the publisher put in the stream ('k'
messages), which cross-checks the generator's own book against this one.
"""
import csv
import struct
import sys
import time
from collections import defaultdict

MASK = (1 << 64) - 1


def level_hash(price, side, qty):
    """Must match tf::level_hash in include/tf/wire.hpp."""
    x = ((((price << 1) | side) * 0x9E3779B97F4A7C15) + qty) & MASK
    x ^= x >> 32
    x = (x * 0xD6E8FEB86659FD93) & MASK
    x ^= x >> 32
    return x


def main(d):
    orders = {}                                   # ref -> [locate, side, price, qty]
    levels = defaultdict(lambda: defaultdict(int))  # (locate, side) -> {price: aggregate qty}
    counts = defaultdict(int)
    chk_ok = chk_bad = 0

    def take(o, q):
        book = levels[(o[0], o[1])]
        book[o[2]] -= q
        if book[o[2]] == 0:
            del book[o[2]]

    t0 = time.time()
    buf = open(f"{d}/packets.bin", "rb").read()
    pos = npkt = nmsg = 0
    expected = None
    while pos < len(buf):
        (plen,) = struct.unpack_from("<H", buf, pos)
        pos += 2
        pkt = buf[pos:pos + plen]
        pos += plen
        npkt += 1
        seq, count = struct.unpack_from(">QH", pkt, 10)
        if expected is not None and seq != expected:
            raise SystemExit(f"sequence break in packets.bin: expected {expected}, got {seq}")
        expected = seq + count
        q = 20
        for _ in range(count):
            (l,) = struct.unpack_from(">H", pkt, q)
            m = pkt[q + 2:q + 2 + l]
            q += 2 + l
            nmsg += 1
            t = chr(m[0])
            counts[t] += 1
            (loc,) = struct.unpack_from(">H", m, 1)
            (ref,) = struct.unpack_from(">Q", m, 11)
            if t == "A":
                side = chr(m[19])
                shares, = struct.unpack_from(">I", m, 20)
                price, = struct.unpack_from(">I", m, 32)
                orders[ref] = [loc, side, price, shares]
                levels[(loc, side)][price] += shares
            elif t in ("E", "X"):
                o = orders[ref]
                shares, = struct.unpack_from(">I", m, 19)
                take(o, shares)
                o[3] -= shares
                if o[3] == 0:
                    del orders[ref]
            elif t == "D":
                o = orders.pop(ref)
                take(o, o[3])
            elif t == "U":
                o = orders.pop(ref)
                take(o, o[3])
                new_ref, shares, price = struct.unpack_from(">QII", m, 19)
                orders[new_ref] = [o[0], o[1], price, shares]
                levels[(o[0], o[1])][price] += shares
            elif t == "k":
                h = 0
                for side_code, side in ((0, "B"), (1, "S")):
                    for price, qty in levels[(loc, side)].items():
                        h = (h + level_hash(price, side_code, qty)) & MASK
                if h == ref:
                    chk_ok += 1
                else:
                    chk_bad += 1
            else:
                raise SystemExit(f"unexpected message type {t!r}")

    py = {(loc, side, price): qty for (loc, side), book in levels.items() for price, qty in book.items()}
    cpp, best = {}, {}
    for row in csv.DictReader(open(f"{d}/book.csv")):
        loc, side, price, qty = int(row["locate"]), row["side"], int(row["price"]), int(row["qty"])
        if side.startswith("BEST"):
            best[(loc, side)] = price
        else:
            cpp[(loc, side, price)] = qty

    missing = [k for k in py if k not in cpp]
    extra = [k for k in cpp if k not in py]
    wrong = [k for k in py if k in cpp and py[k] != cpp[k]]
    bad_best = crossed = 0
    for (loc, key), cpp_price in best.items():
        side = "B" if key == "BEST_BID" else "S"
        prices = levels[(loc, side)].keys()
        want = (max(prices) if side == "B" else min(prices)) if prices else 0
        if want != cpp_price:
            bad_best += 1
    for loc in {k[0] for k in best}:
        bid, ask = best.get((loc, "BEST_BID"), 0), best.get((loc, "BEST_ASK"), 0)
        if bid and ask and bid >= ask:
            crossed += 1

    dt = time.time() - t0
    print(f"python rebuild: {nmsg} messages in {npkt} packets, {len(orders)} live orders, {len(py)} price levels "
          f"({dt:.1f} s, {nmsg / dt / 1e6:.2f} M msg/s)")
    print("message mix:", dict(sorted(counts.items())))
    print(f"levels only in python: {len(missing)}, only in C++: {len(extra)}, quantity mismatches: {len(wrong)}, "
          f"best bid/ask mismatches: {bad_best} of {len(best)}, crossed books: {crossed}")
    print(f"publisher checksums recomputed in python: {chk_ok} ok, {chk_bad} bad")
    ok = not (missing or extra or wrong or bad_best or crossed or chk_bad)
    print("BOOKS MATCH" if ok else "BOOKS DIFFER")
    return 0 if ok else 1


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1]))
