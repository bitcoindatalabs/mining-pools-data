"""update_metrics.py

Computes `metrics/pool_metrics.json` and `metrics/pool_growth.json` directly from
`attribution/blocks_*.parquet` (or `--from-lake` `block_pool.parquet`) and `registry/`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from paths import add_path_args, resolve_paths  # noqa: E402


def _write_compact_json(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, path)


def main() -> int:
    ap = argparse.ArgumentParser(description="Compute pool_metrics.json and pool_growth.json.")
    add_path_args(ap)
    ap.add_argument("--from-lake", action="store_true", help="read from <lake-dir>/block_pool.parquet instead of attribution/blocks_*.parquet")
    ap.add_argument("--max-height", type=int, default=None, help="optional height cap for reproducible comparisons")
    a = ap.parse_args()

    p = resolve_paths(a.data_root, a.lake_dir, a.chain_parts)
    cols = ["height", "time", "pool", "host_pool"]
    if a.from_lake and p.block_pool.exists():
        print(f"Loading {p.block_pool} ...")
        df = pd.read_parquet(p.block_pool, columns=cols)
    else:
        files = sorted(p.attribution.glob("blocks_*.parquet"))
        if not files:
            raise FileNotFoundError(f"No attribution/blocks_*.parquet files found in {p.attribution}")
        print(f"Loading {len(files)} yearly files from {p.attribution} ...")
        df = pd.concat([pd.read_parquet(f, columns=cols) for f in files], ignore_index=True)
        df = df.sort_values("height").reset_index(drop=True)

    if a.max_height is not None:
        df = df[df["height"] <= a.max_height].reset_index(drop=True)
    print(f"  {len(df):,} blocks loaded")

    df["date"] = pd.to_datetime(df["time"], unit="s", utc=True)

    slug_to_name = json.loads((p.registry / "lookup_slug_to_name.json").read_text(encoding="utf-8"))
    enriched = json.loads(p.enriched_registry.read_text(encoding="utf-8"))

    name_to_link: dict[str, str] = {}
    for section in ("payout_addresses", "coinbase_tags"):
        for entry in enriched.get(section, {}).values():
            name = entry.get("name", "")
            link = entry.get("link", "")
            if name:
                name_to_link[name] = link

    pool_meta = {name: {"link": link} for name, link in name_to_link.items()}

    # bdl-063: per-pool metrics & ecosystem count use `pool` (most specific operator)
    known = df[df["pool"] != "unknown"]
    grouped = known.groupby("pool").agg(
        first_block_mined=("height", "min"),
        first_seen_date=("date", "min"),
        last_block_mined=("height", "max"),
        last_seen_date=("date", "max"),
        lifetime_blocks=("height", "count"),
    )

    max_date = df["date"].max()
    last_month_start = max_date - pd.DateOffset(days=30)
    last_month_blocks = df[df["date"] >= last_month_start]
    last_month_total = len(last_month_blocks)

    last_month_counts = last_month_blocks[last_month_blocks["pool"] != "unknown"].groupby("pool").size()
    last_month_share = (last_month_counts / last_month_total * 100).round(2)

    grouped["first_seen_date"] = grouped["first_seen_date"].dt.strftime("%Y-%m-%d")
    grouped["last_seen_date"] = grouped["last_seen_date"].dt.strftime("%Y-%m-%d")

    for slug, row in grouped.iterrows():
        name = slug_to_name.get(slug, slug)
        if name not in pool_meta:
            pool_meta[name] = {"link": ""}
        pool_meta[name]["first_block_mined"] = int(row["first_block_mined"])
        pool_meta[name]["first_seen_date"] = row["first_seen_date"]
        pool_meta[name]["last_block_mined"] = int(row["last_block_mined"])
        pool_meta[name]["last_seen_date"] = row["last_seen_date"]
        pool_meta[name]["lifetime_blocks"] = int(row["lifetime_blocks"])
        pool_meta[name]["last_month_share_pct"] = float(last_month_share.get(slug, 0.0))

    _write_compact_json(p.metrics / "pool_metrics.json", pool_meta)
    print(f"  Wrote pool_metrics.json with metrics for {len(grouped)} pools")

    df["month_key"] = df["date"].dt.strftime("%Y-%m")
    months = sorted(df["month_key"].unique())

    cumulative_counts = []
    seen = set()
    month_to_pools = df.groupby("month_key")["pool"].unique()
    for m in months:
        if m in month_to_pools:
            for pool_slug in month_to_pools[m]:
                if pool_slug != "unknown":
                    seen.add(pool_slug)
        cumulative_counts.append(len(seen))

    ecosystem = {
        "months": months,
        "cumulativePools": cumulative_counts,
        "registry_version": enriched.get("registry_version"),
        "pool_sources": {k: v.get("sha") or v.get("md5") for k, v in enriched.get("sources", {}).items()},
    }
    _write_compact_json(p.metrics / "pool_growth.json", ecosystem)
    print(f"  Wrote pool_growth.json with {len(months)} months")
    return 0


if __name__ == "__main__":
    sys.exit(main())
