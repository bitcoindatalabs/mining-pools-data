"""sync_to_site.py

Builds and copies the static dashboard artifacts from `mining-pools-data` into a
`bitcoin-mining-pools` checkout's `dashboard/data/` directory:
  - dashboard/data/blocks_pre_2021.parquet   (height < 664,063, int32 height, snappy)
  - dashboard/data/blocks_post_2021.parquet  (height >= 664,063, int64 height, snappy)
  - dashboard/data/{pool_metrics,pool_growth,forensics_data}.json
  - dashboard/data/lookup/{pools_enriched,pool_profiles,lookup_slug_to_name,pool_conflicts,pool_types,pool_facts,pool_list_status}.json

Leaves static editorial files (such as `dashboard/data/lookup/timelines.json`) untouched.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from paths import add_path_args, resolve_paths  # noqa: E402

POST_2021_HEIGHT = 664_063


def _load_blocks(p, from_lake: bool) -> pd.DataFrame:
    cols = ["height", "time", "pool", "host_pool"]
    if from_lake and p.block_pool.exists():
        df = pd.read_parquet(p.block_pool, columns=cols)
    else:
        files = sorted(p.attribution.glob("blocks_*.parquet"))
        if not files:
            raise FileNotFoundError(f"No yearly attribution files in {p.attribution}")
        df = pd.concat([pd.read_parquet(f, columns=cols) for f in files], ignore_index=True)
    df = df.sort_values("height").reset_index(drop=True)
    return pd.DataFrame({
        "height": df["height"].astype("int64"),
        "pool": df["pool"],
        "host_pool": df["host_pool"],
        "date": pd.to_datetime(df["time"], unit="s", utc=True).dt.as_unit("us"),
    })


def _write_site_parquet(path: Path, part: pd.DataFrame, reg_version: str, sources_json: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp.parquet")
    t = pa.Table.from_pandas(part.reset_index(drop=True), preserve_index=False)
    t = t.replace_schema_metadata({
        **(t.schema.metadata or {}),
        b"registry_version": reg_version.encode(),
        b"sources": sources_json.encode(),
    })
    pq.write_table(t, tmp, compression="snappy", use_dictionary=["pool", "host_pool"], write_statistics=True)
    os.replace(tmp, path)


def main() -> int:
    ap = argparse.ArgumentParser(description="Sync mining-pools-data outputs into bitcoin-mining-pools/dashboard/data.")
    add_path_args(ap)
    ap.add_argument("--site-dir", default=None,
                    help="target bitcoin-mining-pools directory (default: $BITCOIN_MINING_POOLS_DIR or <parent>/bitcoin-mining-pools)")
    ap.add_argument("--from-lake", action="store_true", help="read attribution from <lake-dir>/block_pool.parquet")
    ap.add_argument("--dry-run", action="store_true", help="validate inputs and print planned writes without modifying --site-dir")
    a = ap.parse_args()

    p = resolve_paths(a.data_root, a.lake_dir, a.chain_parts)
    site_dir = Path(a.site_dir or os.environ.get("BITCOIN_MINING_POOLS_DIR") or (p.data_root.parent / "bitcoin-mining-pools")).resolve()
    dash_data = site_dir / "dashboard" / "data"
    lookup_dst = dash_data / "lookup"
    if not site_dir.is_dir():
        print(f"ERROR: site dir not found: {site_dir}", file=sys.stderr)
        return 1

    reg = json.loads(p.enriched_registry.read_text(encoding="utf-8"))
    reg_version = reg["registry_version"]
    sources_json = json.dumps(reg["sources"])

    df = _load_blocks(p, a.from_lake)
    pre = df[df["height"] < POST_2021_HEIGHT].astype({"height": "int32"})
    post = df[df["height"] >= POST_2021_HEIGHT]

    json_copies = [
        (p.metrics / "pool_metrics.json", dash_data / "pool_metrics.json"),
        (p.metrics / "pool_growth.json", dash_data / "pool_growth.json"),
        (p.metrics / "forensics_data.json", dash_data / "forensics_data.json"),
        (p.registry / "pools_enriched.json", lookup_dst / "pools_enriched.json"),
        (p.registry / "pool_profiles.json", lookup_dst / "pool_profiles.json"),
        (p.registry / "lookup_slug_to_name.json", lookup_dst / "lookup_slug_to_name.json"),
        (p.registry / "pool_conflicts.json", lookup_dst / "pool_conflicts.json"),
        (p.registry / "pool_types.json", lookup_dst / "pool_types.json"),
        (p.metrics / "pool_facts.json", lookup_dst / "pool_facts.json"),
        (p.status / "pool_list_status.json", lookup_dst / "pool_list_status.json"),
    ]
    for src, _dst in json_copies:
        if not src.exists():
            print(f"ERROR: missing input {src}", file=sys.stderr)
            return 1

    tag = "[dry-run] " if a.dry_run else ""
    print(f"{tag}sync_to_site -> {dash_data} (registry {reg_version}, tip {int(df['height'].max()):,})")
    print(f"  {tag}blocks_pre_2021.parquet: {len(pre):,} rows")
    print(f"  {tag}blocks_post_2021.parquet: {len(post):,} rows")
    if not a.dry_run:
        _write_site_parquet(dash_data / "blocks_pre_2021.parquet", pre, reg_version, sources_json)
        _write_site_parquet(dash_data / "blocks_post_2021.parquet", post, reg_version, sources_json)
        lookup_dst.mkdir(parents=True, exist_ok=True)
        for src, dst in json_copies:
            tmp = dst.with_name(dst.name + ".tmp")
            shutil.copyfile(src, tmp)
            os.replace(tmp, dst)
    for src, dst in json_copies:
        print(f"  {tag}{src.relative_to(p.data_root)} -> {dst.relative_to(site_dir)} ({src.stat().st_size:,} B)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
