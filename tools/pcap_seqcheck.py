#!/usr/bin/env python3
"""Is the gap on the wire, or only in the handler?

usage: pcap_seqcheck.py <capture.pcap> [--port 30001] [--handler-json handler.json] [--tcpdump-log FILE]

Reads a tcpdump capture and walks the MoldUDP64 sequence numbers of every
datagram sent to the feed port. A discontinuity in the capture means the
packet never reached this host's network stack: it was lost on the wire or
never sent. A clean capture next to a handler that reports gaps means the
packets arrived and were lost afterwards, and the next counter to read is the
socket buffer (RcvbufErrors).

It also counts the recovery traffic, so a recovery can be read straight off
the capture: unicast re-requests out and replies back on port + 1, and
snapshot connections to TCP port + 2.

No dependencies: the classic pcap format is parsed by hand.
"""
import argparse
import json
import re
import struct
import sys

LINK_HDR = {1: 14, 113: 16, 276: 20}  # Ethernet (tcpdump -i lo), Linux cooked v1 and v2 (-i any)


def packets(path):
    """Yield (timestamp_seconds, link_type, frame_bytes)."""
    with open(path, "rb") as f:
        gh = f.read(24)
        if len(gh) < 24:
            raise SystemExit("not a pcap file")
        magic = struct.unpack("<I", gh[:4])[0]
        if magic in (0xA1B2C3D4, 0xA1B23C4D):
            end = "<"
        elif magic in (0xD4C3B2A1, 0x4D3CB2A1):
            end = ">"
        else:
            raise SystemExit("not a classic pcap file (pcapng? capture with tcpdump -w)")
        nanos = magic in (0xA1B23C4D, 0x4D3CB2A1)
        link = struct.unpack(end + "I", gh[20:24])[0]
        while True:
            rh = f.read(16)
            if len(rh) < 16:
                return
            sec, frac, incl, _orig = struct.unpack(end + "IIII", rh)
            data = f.read(incl)
            if len(data) < incl:
                return
            yield sec + frac / (1e9 if nanos else 1e6), link, data


def udp_payload(link, frame):
    """(src_port, dst_port, payload) for an IPv4 UDP frame, else None."""
    off = LINK_HDR.get(link)
    if off is None or len(frame) < off + 28:
        return None
    ip = frame[off:]
    if ip[0] >> 4 != 4 or ip[9] != 17:
        return None
    ihl = (ip[0] & 0xF) * 4
    if len(ip) < ihl + 8:
        return None
    sport, dport = struct.unpack(">HH", ip[ihl:ihl + 4])
    return sport, dport, ip[ihl + 8:]


def tcp_syn_port(link, frame):
    """Destination port of a TCP connection attempt (SYN without ACK), else None."""
    off = LINK_HDR.get(link)
    if off is None or len(frame) < off + 34:
        return None
    ip = frame[off:]
    if ip[0] >> 4 != 4 or ip[9] != 6:
        return None
    ihl = (ip[0] & 0xF) * 4
    if len(ip) < ihl + 14:
        return None
    flags = ip[ihl + 13]
    return struct.unpack(">H", ip[ihl + 2:ihl + 4])[0] if (flags & 0x12) == 0x02 else None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pcap")
    ap.add_argument("--port", type=int, default=30001)
    ap.add_argument("--handler-json")
    ap.add_argument("--tcpdump-log")
    ap.add_argument("--show", type=int, default=5, help="how many wire gaps to list")
    a = ap.parse_args()

    feed = msgs = heartbeats = dup_captures = backwards = requests = replies = req_msgs = reply_msgs = snapshots = 0
    expected = session = t_first = t_last = None
    gaps, sessions = [], []
    for ts, link, frame in packets(a.pcap):
        u = udp_payload(link, frame)
        if not u:
            if tcp_syn_port(link, frame) == a.port + 2:
                snapshots += 1
            continue
        sport, dport, p = u
        if len(p) < 20:
            continue
        seq, count = struct.unpack(">QH", p[10:20])
        n = 0 if count == 0xFFFF else count
        if dport == a.port:
            feed += 1
            t_first = ts if t_first is None else t_first
            t_last = ts
            if p[:10] != session:  # a new session restarts the sequence
                session = p[:10]
                sessions.append((ts, session.decode("ascii", "replace"), seq))
                expected = None
            if count == 0:
                heartbeats += 1
            if expected is not None and seq != expected:
                if seq > expected:
                    gaps.append((ts, expected, seq - expected))
                elif seq + n <= expected:
                    if n:
                        dup_captures += 1
                    continue
                else:
                    backwards += 1
            msgs += n
            if expected is None or seq + n > expected:
                expected = seq + n
        elif dport == a.port + 1:
            requests += 1
            req_msgs += n
        elif sport == a.port + 1:
            replies += 1
            reply_msgs += n

    print(f"capture: {feed:,} feed datagrams to port {a.port} carrying {msgs:,} messages"
          + (f" over {t_last - t_first:.2f} s" if feed else "") + f", {heartbeats} heartbeats, {len(sessions)} session(s)")
    print(f"wire:    {len(gaps)} sequence gaps ({sum(g[2] for g in gaps):,} messages missing), "
          f"{dup_captures} duplicates, {backwards} overlapping")
    for ts, exp, miss in gaps[:a.show]:
        print(f"           +{ts - t_first:9.6f} s  expected {exp}, next packet starts {exp + miss}: {miss} messages missing")
    if len(gaps) > a.show:
        print(f"           ... and {len(gaps) - a.show} more")
    print(f"recover: {requests} re-requests to port {a.port + 1} asking for {req_msgs:,} messages, "
          f"{replies} replies carrying {reply_msgs:,} messages; {snapshots} snapshot connection{'s' if snapshots != 1 else ''} "
          f"to TCP port {a.port + 2}")

    cap_drops = None
    if a.tcpdump_log:
        m = re.search(r"(\d+) packets dropped by kernel", open(a.tcpdump_log).read())
        cap_drops = int(m.group(1)) if m else None
        print(f"tcpdump: {cap_drops if cap_drops is not None else '?'} packets dropped by the capture itself")

    if a.handler_json:
        h = json.load(open(a.handler_json))
        print(f"handler: {h['gaps']} gaps ({h['gap_msgs']:,} messages), {h['rerequests']} re-requests, {h['snapshots']} snapshots loaded, "
              f"RcvbufErrors {h['rcvbuf_errors']}, socket drops {h['socket_drops']}, applied {h['msgs']:,} messages, "
              f"book checksums {h['chk_ok']:,} ok / {h['chk_bad']} bad")
        if cap_drops:
            verdict = "INCONCLUSIVE: the capture dropped packets, so gaps in it prove nothing. Capture with a larger -B."
        elif gaps and h["gaps"]:
            verdict = ("ON THE WIRE: the capture has the same holes the handler saw. The packets never reached this "
                       "host's stack; look at the sender, the switch and the NIC, not at the handler.")
        elif not gaps and h["gaps"]:
            verdict = ("ONLY IN THE HANDLER: every sequence number is in the capture, yet the handler saw gaps. The packets "
                       f"arrived and were dropped on this host (RcvbufErrors {h['rcvbuf_errors']}): the reader was too slow "
                       "or was descheduled.")
        elif gaps and not h["gaps"]:
            verdict = "CAPTURE ONLY: holes in the capture but none in the handler; suspect the capture."
        else:
            verdict = "CLEAN: no gaps on the wire and none in the handler."
        print("verdict: " + verdict)
    return 0


if __name__ == "__main__":
    sys.exit(main())
