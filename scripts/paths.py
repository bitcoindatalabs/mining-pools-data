"""Shared path resolution for mining-pools-data pipeline scripts.

Precedence for every directory:
  1. explicit argument (--data-root, --lake-dir, --chain-parts)
  2. environment variable (MINING_POOLS_DATA_DIR, MINING_LAKE_DIR, CHAIN_PARTS_DIR)
  3. default (repo root containing this script's parent; /data/bitcoin/data/mining; /data/bitcoin/data/chain/parts)
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DATA_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LAKE_DIR = Path("/data/bitcoin/data/mining")
DEFAULT_CHAIN_PARTS = Path("/data/bitcoin/data/chain/parts")


@dataclass(frozen=True)
class RepoPaths:
    data_root: Path
    lake_dir: Path
    chain_parts: Path

    @property
    def sources(self) -> Path:
        return self.data_root / "sources"

    @property
    def registry(self) -> Path:
        return self.data_root / "registry"

    @property
    def attribution(self) -> Path:
        return self.data_root / "attribution"

    @property
    def metrics(self) -> Path:
        return self.data_root / "metrics"

    @property
    def status(self) -> Path:
        return self.data_root / "status"

    @property
    def lock_file(self) -> Path:
        return self.sources / "pool_sources.lock.json"

    @property
    def supplement_file(self) -> Path:
        return self.sources / "pools_supplement.json"

    @property
    def enriched_registry(self) -> Path:
        return self.registry / "pools_enriched.json"

    @property
    def coinbase_blocks(self) -> Path:
        return self.lake_dir / "coinbase_blocks.parquet"

    @property
    def block_pool(self) -> Path:
        return self.lake_dir / "block_pool.parquet"

    @property
    def jlopp_csv(self) -> Path:
        return self.lake_dir / "blocks.csv"

    @property
    def lake_registry_dir(self) -> Path:
        return self.lake_dir / "registry"

    @property
    def runs_dir(self) -> Path:
        return self.lake_dir / "runs"


def add_path_args(ap: argparse.ArgumentParser) -> None:
    """Register standard --data-root / --lake-dir / --chain-parts CLI flags."""
    ap.add_argument("--data-root", default=None, help="mining-pools-data root (default: $MINING_POOLS_DATA_DIR or repo root)")
    ap.add_argument("--lake-dir", default=None, help="private mining lake dir (default: $MINING_LAKE_DIR or /data/bitcoin/data/mining)")
    ap.add_argument("--chain-parts", default=None, help="chain lake parts dir (default: $CHAIN_PARTS_DIR or /data/bitcoin/data/chain/parts)")


def resolve_paths(
    data_root: str | Path | None = None,
    lake_dir: str | Path | None = None,
    chain_parts: str | Path | None = None,
) -> RepoPaths:
    dr = Path(data_root or os.environ.get("MINING_POOLS_DATA_DIR") or DEFAULT_DATA_ROOT).resolve()
    ld = Path(lake_dir or os.environ.get("MINING_LAKE_DIR") or DEFAULT_LAKE_DIR).resolve()
    cp = Path(chain_parts or os.environ.get("CHAIN_PARTS_DIR") or DEFAULT_CHAIN_PARTS).resolve()
    return RepoPaths(data_root=dr, lake_dir=ld, chain_parts=cp)
