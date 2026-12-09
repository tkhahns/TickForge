#!/usr/bin/env python3
"""Tick analysis over a TickForge Parquet export, with DuckDB and pandas.

usage: analyze_ticks.py <ticks.parquet> [--md OUT.md] [--top 8]

Works on both store modes and says which one it found:

  all   one row per order message (A add, D delete, U replace, E execute,
        X cancel), with price and side resolved from the book
  bbo   trades (T) and best-bid/offer changes (Q) only

Besides the descriptive tables, it runs checks that only hold if the whole
path is right, from the wire through the sequencer and the book to the store:

  - a book is never crossed: at every quote change, best bid < best ask
  - every trade prints at the touch: its price equals the best price on the
    resting side just before it (bbo mode)
  - executed volume never exceeds what was added (all mode)
"""
import argparse
import sys

import duckdb

PX = 10000.0  # prices carry four implied decimals


def show(title, df, out):
    out.append(f"\n### {title}\n")
    out.append(df.to_markdown(index=False, floatfmt=",.4f") if hasattr(df, "to_markdown") and _has_tabulate() else "```\n" + df.to_string(index=False) + "\n```")
    print(f"\n== {title}")
    print(df.to_string(index=False))


def _has_tabulate():
    try:
        import tabulate  # noqa: F401
        return True
    except ImportError:
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("parquet")
    ap.add_argument("--md")
    ap.add_argument("--top", type=int, default=8)
    a = ap.parse_args()

    con = duckdb.connect()
    con.execute(f"CREATE VIEW t AS SELECT *, file_row_number AS rn FROM read_parquet('{a.parquet}', file_row_number = true)")
    out = [f"# Tick analysis: `{a.parquet}`"]
    ok = True

    rows, t0, t1, syms = con.execute("SELECT count(*), min(ts), max(ts), count(DISTINCT locate) FROM t").fetchone()
    if rows == 0:
        sys.exit("no rows")
    types = {r[0] for r in con.execute("SELECT DISTINCT type FROM t").fetchall()}
    mode = "bbo" if types & {"T", "Q"} else "all"
    span_ms = (t1 - t0) / 1e6
    head = (f"{rows:,} rows, {syms} symbols, store mode `{mode}`, exchange-time span {span_ms:,.1f} ms "
            f"({rows / max(span_ms, 1e-9) * 1e3 / 1e6:,.2f} M rows per second of exchange time)")
    print(head)
    out.append("\n" + head)

    show("Rows by type", con.execute("""
        SELECT type, count(*) AS rows, round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct,
               sum(qty) AS shares, round(avg(price) / 10000, 4) AS avg_price
        FROM t GROUP BY type ORDER BY rows DESC""").df(), out)

    # The guide's example query, verbatim in spirit: one symbol, counted by type.
    show("DuckDB: rows for locate = 7, by type", con.execute(
        f"SELECT type, count(*) AS rows FROM '{a.parquet}' WHERE locate = 7 GROUP BY type ORDER BY type").df(), out)

    trade = "T" if mode == "bbo" else "E"
    show(f"Most traded symbols (type {trade})", con.execute(f"""
        SELECT locate, count(*) AS trades, sum(qty) AS shares,
               round(sum(price::DOUBLE * qty) / sum(qty) / {PX}, 4) AS vwap,
               round(min(price) / {PX}, 2) AS low, round(max(price) / {PX}, 2) AS high,
               round(100.0 * sum(CASE WHEN side = 'S' THEN qty ELSE 0 END) / sum(qty), 1) AS pct_lifting_offer
        FROM t WHERE type = '{trade}' GROUP BY locate ORDER BY shares DESC LIMIT {a.top}""").df(), out)

    show("Trade size distribution", con.execute(f"""
        SELECT qty AS shares, count(*) AS trades, round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS pct
        FROM t WHERE type = '{trade}' GROUP BY qty ORDER BY qty LIMIT 12""").df(), out)

    show("Activity per 10 ms of exchange time", con.execute(f"""
        WITH b AS (SELECT (ts - {t0}) // 10000000 AS bucket, count(*) AS rows,
                          sum(CASE WHEN type = '{trade}' THEN 1 ELSE 0 END) AS trades FROM t GROUP BY 1)
        SELECT count(*) AS buckets, min(rows) AS min_rows, round(avg(rows)) AS mean_rows,
               quantile_cont(rows, 0.99)::BIGINT AS p99_rows, max(rows) AS max_rows, round(avg(trades), 1) AS mean_trades
        FROM b""").df(), out)

    if mode == "bbo":
        # Rebuild each symbol's best bid and offer as of every row by carrying the last quote forward.
        con.execute("""
            CREATE TEMP TABLE q AS
            SELECT rn, ts, locate, type, side, price, qty,
                   last_value(CASE WHEN type = 'Q' AND side = 'B' THEN price::BIGINT END IGNORE NULLS)
                       OVER (PARTITION BY locate ORDER BY rn ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS bid_before,
                   last_value(CASE WHEN type = 'Q' AND side = 'S' THEN price::BIGINT END IGNORE NULLS)
                       OVER (PARTITION BY locate ORDER BY rn ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS ask_before,
                   last_value(CASE WHEN type = 'Q' AND side = 'B' THEN price::BIGINT END IGNORE NULLS)
                       OVER (PARTITION BY locate ORDER BY rn ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS bid,
                   last_value(CASE WHEN type = 'Q' AND side = 'S' THEN price::BIGINT END IGNORE NULLS)
                       OVER (PARTITION BY locate ORDER BY rn ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ask
            FROM t""")
        show("Quoted spread, in cents, over every quote change", con.execute("""
            SELECT count(*) AS quote_changes, round(avg(ask - bid) / 100, 3) AS mean_spread,
                   (quantile_cont(ask - bid, 0.5) / 100)::BIGINT AS p50, (quantile_cont(ask - bid, 0.99) / 100)::BIGINT AS p99,
                   (max(ask - bid) / 100)::BIGINT AS widest
            FROM q WHERE type = 'Q' AND bid > 0 AND ask > 0""").df(), out)
        show("Widest and tightest symbols by mean spread (cents)", con.execute(f"""
            (SELECT 'tightest' AS which, locate, round(avg(ask - bid) / 100, 3) AS mean_spread, count(*) AS quote_changes
             FROM q WHERE type = 'Q' AND bid > 0 AND ask > 0 GROUP BY locate ORDER BY mean_spread LIMIT 3)
            UNION ALL
            (SELECT 'widest', locate, round(avg(ask - bid) / 100, 3), count(*)
             FROM q WHERE type = 'Q' AND bid > 0 AND ask > 0 GROUP BY locate ORDER BY 3 DESC LIMIT 3)""").df(), out)

        crossed = con.execute("SELECT count(*) FROM q WHERE type = 'Q' AND bid > 0 AND ask > 0 AND bid >= ask").fetchone()[0]
        quotes = con.execute("SELECT count(*) FROM q WHERE type = 'Q'").fetchone()[0]
        # A trade against a resting bid (side B) prints at the best bid just before it, and likewise for the offer.
        trades, off_touch = con.execute("""
            SELECT count(*), sum(CASE WHEN price <> (CASE WHEN side = 'B' THEN bid_before ELSE ask_before END) THEN 1 ELSE 0 END)
            FROM q WHERE type = 'T' AND (CASE WHEN side = 'B' THEN bid_before ELSE ask_before END) IS NOT NULL""").fetchone()
        off_touch = off_touch or 0
        checks = [("book never crossed (best bid < best ask at every quote change)", crossed == 0, f"{crossed} of {quotes:,} quote changes crossed"),
                  ("every trade prints at the touch", off_touch == 0, f"{off_touch} of {trades:,} trades away from the best price")]
    else:
        # Volume conservation per symbol: shares removed can never exceed shares added.
        bad = con.execute("""
            WITH v AS (SELECT locate,
                              sum(CASE WHEN type IN ('A', 'U') THEN qty::BIGINT ELSE 0 END) AS added,
                              sum(CASE WHEN type IN ('E', 'X', 'D') THEN qty::BIGINT ELSE 0 END) AS removed
                       FROM t GROUP BY locate)
            SELECT count(*) FROM v WHERE removed > added""").fetchone()[0]
        zero = con.execute("SELECT count(*) FROM t WHERE price = 0 OR (qty = 0 AND type <> 'D')").fetchone()[0]
        sides = con.execute("SELECT count(*) FROM t WHERE side NOT IN ('B', 'S')").fetchone()[0]
        checks = [("removed volume never exceeds added volume, per symbol", bad == 0, f"{bad} symbols violate it"),
                  ("every row has a resolved price", zero == 0, f"{zero} rows with no price or quantity"),
                  ("every row has a resolved side", sides == 0, f"{sides} rows with no side")]
        show("Order flow by side", con.execute("""
            SELECT side, sum(CASE WHEN type = 'A' THEN 1 ELSE 0 END) AS adds, sum(CASE WHEN type = 'D' THEN 1 ELSE 0 END) AS deletes,
                   sum(CASE WHEN type = 'U' THEN 1 ELSE 0 END) AS replaces, sum(CASE WHEN type = 'E' THEN 1 ELSE 0 END) AS executions,
                   sum(CASE WHEN type = 'X' THEN 1 ELSE 0 END) AS cancels
            FROM t GROUP BY side ORDER BY side""").df(), out)

    # pandas: per-symbol trade summary, the kind of frame a notebook starts from
    df = con.execute(f"SELECT locate, ts, price / {PX} AS price, qty FROM t WHERE type = '{trade}'").df()
    if len(df):
        g = df.groupby("locate")
        summary = g.agg(trades=("qty", "size"), shares=("qty", "sum"), first=("price", "first"), last=("price", "last"),
                        low=("price", "min"), high=("price", "max"))
        summary["range_bps"] = (summary["high"] - summary["low"]) / summary["first"] * 1e4
        d = summary["range_bps"].describe(percentiles=[0.5, 0.9, 0.99]).to_frame().T.round(2)
        show("pandas: per-symbol trade price range, basis points", d, out)

    print("\n== Consistency checks")
    out.append("\n### Consistency checks\n")
    for name, passed, detail in checks:
        line = f"{'PASS' if passed else 'FAIL'}  {name}: {detail}"
        print("  " + line)
        out.append(f"- {line}")
        ok &= passed

    if a.md:
        with open(a.md, "w") as f:
            f.write("\n".join(out) + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
