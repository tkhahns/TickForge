#!/usr/bin/env python3
"""Tabulate a throughput sweep written by tools/run_throughput.sh.

usage: throughput_table.py <outdir> <rate> [<rate> ...]      rates in millions of messages per second

A step passes only if the handler saw 0 gaps, 0 RcvbufErrors, 0 socket drops
and 0 checksum mismatches AND the sender held its schedule (achieved at least
99.5% of the offered rate). A sender that falls behind is offering less than
the step claims, so that step proves nothing about the receiver.
"""
import json
import os
import sys


def main():
    out, rates = sys.argv[1], sys.argv[2:]
    rows, md = [], ["| Offered | Sent | Applied | Messages | Gaps | RcvbufErrors | Socket drops | Checksums ok / bad | recvmmsg + apply = full path | Packets per recvmmsg | Result |",
                    "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |"]
    hdr = (f"{'offered':>8}{'sent':>8}{'applied':>9}{'messages':>13}{'gaps':>6}{'RcvbufErr':>10}{'sockdrop':>9}{'chk ok/bad':>13}"
           f"{'rx ns':>7}{'apply ns':>9}{'full ns':>8}{'pkt/call':>9}{'lag ms':>8}  result")
    print(hdr)
    print("-" * len(hdr))
    best_pass, first_fail = None, None
    for r in rates:
        d = os.path.join(out, f"{r}M")
        try:
            h = json.load(open(os.path.join(d, "handler.json")))
            s = json.load(open(os.path.join(d, "sim.json")))
        except (OSError, json.JSONDecodeError):
            print(f"{r + 'M':>8}  no result")
            continue
        offered = float(r) * 1e6
        on_schedule = s["rate"] >= 0.995 * offered
        clean = h["gaps"] == 0 and h["rcvbuf_errors"] == 0 and h["socket_drops"] == 0 and h["chk_bad"] == 0 and h["msgs"] > 0
        result = "PASS" if clean and on_schedule else ("FAIL" if not clean else "SENDER BEHIND")
        if result == "PASS":
            best_pass = r
        elif first_fail is None:
            first_fail = (r, result)
        print(f"{r + 'M':>8}{s['rate'] / 1e6:>8.2f}{h['rate'] / 1e6:>9.2f}{h['msgs']:>13,}{h['gaps']:>6}{h['rcvbuf_errors']:>10}"
              f"{h['socket_drops']:>9}{str(h['chk_ok']) + '/' + str(h['chk_bad']):>13}{h['recvmmsg_ns_per_msg']:>7.1f}"
              f"{h['apply_ns_per_msg']:>9.1f}{h['full_path_ns_per_msg']:>8.1f}{h['pkts_per_recvmmsg']:>9.1f}{s['max_lag_us'] / 1e3:>8.1f}  {result}")
        md.append(f"| {r}M | {s['rate'] / 1e6:.2f}M | {h['rate'] / 1e6:.2f}M | {h['msgs']:,} | {h['gaps']} | {h['rcvbuf_errors']} | "
                  f"{h['socket_drops']} | {h['chk_ok']:,} / {h['chk_bad']} | {h['recvmmsg_ns_per_msg']:.1f} + {h['apply_ns_per_msg']:.1f} = "
                  f"{h['full_path_ns_per_msg']:.1f} ns | {h['pkts_per_recvmmsg']:.1f} | {result} |")
        rows.append({"offered": offered, "sim": s, "handler": h, "result": result})
    print()
    print(f"highest pass: {best_pass + 'M msg/s' if best_pass else 'none'}; first fail: "
          f"{first_fail[0] + 'M msg/s (' + first_fail[1] + ')' if first_fail else 'none'}")
    with open(os.path.join(out, "summary.md"), "w") as f:
        f.write("\n".join(md) + "\n")
    with open(os.path.join(out, "summary.json"), "w") as f:
        json.dump({"steps": rows, "highest_pass": best_pass, "first_fail": first_fail[0] if first_fail else None}, f, indent=1)


if __name__ == "__main__":
    main()
