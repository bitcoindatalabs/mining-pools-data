"""extract_coinbase.py

Copies the inputs needed by pool attribution from the chain lake (`/data/bitcoin/data/chain/parts/`)
into the private mining lake (`/data/bitcoin/data/mining/coinbase_blocks.parquet`):
  height          int32
  time            int64                 block header time (unix seconds)
  hash            fixed_size_binary[32] block header hash
  scriptsig       binary                coinbase input scriptSig, raw bytes
  payout_scripts  list<binary>          coinbase output scriptPubKeys in vout order, OP_RETURN dropped

Only settled parts are read (neither blocks nor outputs file modified within --settle-minutes).
Incremental by default unless --full.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from paths import add_path_args, resolve_paths  # noqa: E402

SCHEMA = pa.schema([
    ("height", pa.int32()),
    ("time", pa.int64()),
    ("hash", pa.binary(32)),
    ("scriptsig", pa.binary()),
    ("payout_scripts", pa.list_(pa.binary())),
])


def complete_parts(parts_dir: Path, settle_minutes: float):
    """[(lo, hi, blocks_file, outputs_file)] sorted by lo, for settled parts."""
    now = time.time()
    out = []
    for f in parts_dir.glob("blocks_*.parquet"):
        m = re.fullmatch(r"blocks_(\d+)_(\d+)\.parquet", f.name)
        if not m:
            continue
        lo, hi = int(m.group(1)), int(m.group(2))
        of = parts_dir / f"outputs_{lo}_{hi}.parquet"
        if not of.exists():
            continue
        if now - max(f.stat().st_mtime, of.stat().st_mtime) < settle_minutes * 60:
            print(f"  skipping part {lo}-{hi}: modified in the last {settle_minutes} minutes")
            continue
        out.append((lo, hi, str(f), str(of)))
    return sorted(out)


def extract(parts, start: int, max_height: int | None, batch: int = 40) -> pa.Table:
    con = duckdb.connect()
    con.execute("SET threads=8")
    tables = []
    todo = [p for p in parts if p[1] >= start and (max_height is None or p[0] <= max_height)]
    hi_cap = max_height if max_height is not None else 2**31 - 1
    for i in range(0, len(todo), batch):
        chunk = todo[i:i + batch]
        bfiles = [p[2] for p in chunk]
        ofiles = [p[3] for p in chunk]
        t = con.sql(f"""
            WITH b AS (
                SELECT height, time, hash, coinbase_scriptsig AS scriptsig
                FROM read_parquet({bfiles})
                WHERE height >= {start} AND height <= {hi_cap}
            ),
            o AS (
                SELECT height, list(script ORDER BY vout) AS payout_scripts
                FROM read_parquet({ofiles})
                WHERE tx_key = (CAST(height AS BIGINT) << 15)
                  AND height >= {start} AND height <= {hi_cap}
                  AND script IS NOT NULL AND octet_length(script) > 0
                  AND script_type <> 'op_return'
                GROUP BY height
            )
            SELECT b.height::INT AS height, b.time::BIGINT AS time, b.hash, b.scriptsig,
                   coalesce(o.payout_scripts, []::BLOB[]) AS payout_scripts
            FROM b LEFT JOIN o USING (height)
            ORDER BY b.height
        """).to_arrow_table()
        tables.append(t.cast(SCHEMA))
        print(f"  parts {chunk[0][0]:,}-{chunk[-1][1]:,}: {t.num_rows:,} blocks")
    return pa.concat_tables(tables) if tables else SCHEMA.empty_table()


def main() -> int:
    ap = argparse.ArgumentParser(description="Extract coinbase inputs/outputs from chain lake parts.")
    add_path_args(ap)
    ap.add_argument("--full", action="store_true", help="re-extract from height 0")
    ap.add_argument("--max-height", type=int, default=None)
    ap.add_argument("--settle-minutes", type=float, default=15)
    ap.add_argument("--out", default=None, help="override output parquet path (default: <lake-dir>/coinbase_blocks.parquet)")
    a = ap.parse_args()

    p = resolve_paths(a.data_root, a.lake_dir, a.chain_parts)
    out = Path(a.out).resolve() if a.out else p.coinbase_blocks
    out.parent.mkdir(parents=True, exist_ok=True)
    if not p.chain_parts.is_dir():
        print(f"ERROR: chain parts directory not found: {p.chain_parts}", file=sys.stderr)
        return 1

    existing = None
    start = 0
    if out.exists() and not a.full:
        existing = pq.read_table(out)
        if existing.schema != SCHEMA:
            print(f"Schema updated for {out}; re-extracting full table from height 0.")
            existing = None
        elif existing.num_rows:
            start = int(pa.compute.max(existing["height"]).as_py()) + 1

    parts = complete_parts(p.chain_parts, a.settle_minutes)
    if not parts:
        print("ERROR: no complete chain parts found", file=sys.stderr)
        return 1
    print(f"Extracting coinbase data from height {start:,} ({len(parts)} complete parts in {p.chain_parts}) ...")
    t0 = time.time()
    new = extract(parts, start, a.max_height)
    if new.num_rows == 0:
        print("Nothing new to extract.")
        return 0
    table = pa.concat_tables([existing, new]) if existing is not None else new
    h = table["height"].to_numpy()
    if not (h[0] == 0 or existing is not None) or (len(h) > 1 and not (h[1:] - h[:-1] == 1).all()):
        print("ERROR: extracted heights are not contiguous; refusing to write", file=sys.stderr)
        return 1
    tmp = out.with_suffix(".tmp.parquet")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, out)
    print(f"Wrote {out} : {table.num_rows:,} blocks, heights {h[0]:,}-{h[-1]:,} "
          f"({out.stat().st_size / 1e6:.1f} MB, {time.time() - t0:.0f}s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
