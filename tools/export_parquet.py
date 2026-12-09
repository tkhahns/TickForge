#!/usr/bin/env python3
"""Export a TickForge tick-store directory (flat mmap'd column files) to Parquet.

usage: export_parquet.py <tick_dir> <out.parquet>

The column files are mapped, not read: numpy.memmap gives views over the page
cache and Arrow wraps the fixed-width ones without copying. Only rows below
the committed count in `_rows` are exported, so this is safe to run while the
handler is still appending.

Layout written: zstd, 1M-row groups (min/max statistics let readers skip
time ranges), delta-encoded timestamps, dictionary-encoded type, side and
locate. After writing, the file is read back and every column is checked
against the raw store.
"""
import os
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

COLUMNS = [("ts", "<u8", "u64"), ("locate", "<u2", "u16"), ("type", "u1", "u8"),
           ("side", "u1", "u8"), ("price", "<u4", "u32"), ("qty", "<u4", "u32")]


def open_store(src):
    """Row count and one read-only memmap per column."""
    rows = int(np.fromfile(os.path.join(src, "_rows"), dtype="<u8", count=1)[0])
    cols = {}
    for name, dtype, ext in COLUMNS:
        path = os.path.join(src, f"{name}.{ext}")
        if rows == 0:
            cols[name] = np.zeros(0, dtype=dtype)
            continue
        have = os.path.getsize(path) // np.dtype(dtype).itemsize
        if have < rows:
            raise SystemExit(f"{path} holds {have} rows but _rows says {rows}")
        cols[name] = np.memmap(path, dtype=dtype, mode="r", shape=(rows,))
    return rows, cols


def as_char_dictionary(codes):
    """Single ASCII bytes -> dictionary-encoded strings, so queries can say WHERE type = 'A'."""
    uniq, inv = np.unique(np.asarray(codes), return_inverse=True)
    return pa.DictionaryArray.from_arrays(pa.array(inv.astype("int8")), pa.array([chr(c) for c in uniq]))


def main(src, dst):
    rows, cols = open_store(src)
    raw_bytes = sum(c.nbytes for c in cols.values())
    arrays = {name: pa.array(cols[name]) for name, _, _ in COLUMNS}
    for name in ("type", "side"):
        arrays[name] = as_char_dictionary(cols[name])

    table = pa.table(arrays).replace_schema_metadata({
        "tickforge.price_scale": "10000",  # price is an integer with four implied decimals
        "tickforge.ts_unit": "ns since midnight (exchange timestamp)",
        "tickforge.source": os.path.abspath(src),
    })
    pq.write_table(
        table, dst,
        compression="zstd", compression_level=3,
        row_group_size=1 << 20,
        use_dictionary=["type", "side", "locate"],
        column_encoding={"ts": "DELTA_BINARY_PACKED"},  # timestamps climb in small steps
        write_statistics=True,
    )

    # Read back and compare with the raw store, column by column.
    back = pq.read_table(dst)
    ok = back.num_rows == rows
    checks = []
    for name in ("ts", "locate", "price", "qty"):
        raw_sum = int(np.asarray(cols[name], dtype=np.uint64).sum(dtype=np.uint64)) if rows else 0
        pq_sum = int(back.column(name).to_numpy().astype(np.uint64).sum(dtype=np.uint64)) if rows else 0
        same = raw_sum == pq_sum and (rows == 0 or np.array_equal(back.column(name).to_numpy(), np.asarray(cols[name])))
        checks.append((name, raw_sum, same))
        ok &= bool(same)
    for name in ("type", "side"):
        got = np.frombuffer("".join(back.column(name).to_pylist()).encode("ascii"), dtype="u1") if rows else np.zeros(0, "u1")
        same = np.array_equal(got, np.asarray(cols[name]))
        checks.append((name, int(np.asarray(cols[name], dtype=np.uint64).sum()), same))
        ok &= bool(same)

    out_bytes = os.path.getsize(dst)
    meta = pq.ParquetFile(dst).metadata
    print(f"{rows:,} rows: {raw_bytes / 1e6:.1f} MB raw columns -> {out_bytes / 1e6:.1f} MB parquet "
          f"({raw_bytes / max(out_bytes, 1):.1f}x smaller, {out_bytes / max(rows, 1):.1f} bytes/row, "
          f"{meta.num_row_groups} row groups, zstd)")
    for name, total, same in checks:
        print(f"  {name:<7} checksum {total:>22}  {'match' if same else 'MISMATCH'}")
    print("read-back checksums match" if ok else "READ-BACK MISMATCH")
    return 0 if ok else 1


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1], sys.argv[2]))
