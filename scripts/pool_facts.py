"""pool_facts.py

Writes metrics/pool_facts.json: per canonical pool slug, counts, spans, methods,
sub-pool/host relations, former names, and identification notes.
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

METHOD_KEYS = ("tag", "regex", "payout", "jlopp", "cooccurrence", "generic")


def _date(ts) -> str:
    return str(pd.to_datetime(int(ts), unit="s", utc=True).date())


def _span(g: pd.DataFrame) -> dict:
    return {"first_height": int(g["height"].min()), "last_height": int(g["height"].max()),
            "first_date": _date(g["time"].min()), "last_date": _date(g["time"].max())}


def _cooc_sentence(name: str, g: pd.DataFrame, registry: dict) -> str:
    c = g[g["method"] == "cooccurrence"]
    years = sorted(pd.to_datetime(c["time"], unit="s", utc=True).dt.year.unique())
    yr = f"{years[0]}" if len(years) == 1 else f"{years[0]}-{years[-1]}"
    cfg = registry.get("cooccurrence") or {}
    n, share = int(cfg.get("min_identified_blocks", 10)), float(cfg.get("min_share", 1.0))
    share_txt = "all of them" if share >= 1.0 else f"at least {share:.0%} of them"
    return (f"{len(c):,} blocks ({yr}) carry no pool tag but pay the same first output as at least {n} blocks that "
            f"carry a pool tag or pay a listed address, {share_txt} {name}'s; Bitcoin Data Labs labels them {name} "
            f"(co-occurrence).")


def build_pool_facts(df: pd.DataFrame, registry: dict, slug_to_name: dict) -> dict:
    """df: the attribution (height, time, pool, host_pool, method)."""
    df = df[["height", "time", "pool", "host_pool", "method"]]
    sub_notes = {e["slug"]: e.get("note") for e in registry.get("sub_pools", [])}
    id_notes = registry.get("identification_notes", {})
    former = registry.get("former_names", {})
    nested = df[df["pool"] != df["host_pool"]]
    slugs = (set(df["pool"]) | set(df["host_pool"])) - {"unknown"}
    pools = {}
    for slug in sorted(slugs):
        own = df[df["pool"] == slug]
        name = slug_to_name.get(slug, slug)
        e = {"name": name, "former_names": former.get(slug, [])}
        e["host_pools"] = [{"slug": h, "blocks": int(len(g)), **_span(g)}
                           for h, g in nested[nested["pool"] == slug].groupby("host_pool", sort=True)]
        e["host_pools"].sort(key=lambda x: (-x["blocks"], x["slug"]))
        e["sub_pools"] = []
        for s, g in nested[nested["host_pool"] == slug].groupby("pool", sort=True):
            sp = _span(g)
            e["sub_pools"].append({"slug": s, "blocks": int(len(g)), "first_date": sp["first_date"],
                                   "last_date": sp["last_date"]})
        e["sub_pools"].sort(key=lambda x: (-x["blocks"], x["slug"]))
        e["blocks"] = int(len(own))
        e.update(_span(own) if len(own) else {"first_height": None, "last_height": None, "first_date": None,
                                              "last_date": None})
        vc = own["method"].value_counts()
        e["methods"] = {k: int(vc.get(k, 0)) for k in METHOD_KEYS}
        notes = [n for n in (id_notes.get(slug), sub_notes.get(slug)) if n]
        if e["methods"]["cooccurrence"]:
            notes.append(_cooc_sentence(name, own, registry))
        e["identification_note"] = " ".join(notes) or None
        pools[slug] = e
    return {"registry_version": registry["registry_version"],
            "generated_at": pd.Timestamp.now(tz="UTC").isoformat(timespec="seconds"),
            "tip_height": int(df["height"].max()), "pools": pools}


def write_pool_facts(facts: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(facts, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def load_attribution_cols(p, cols: list[str]) -> pd.DataFrame:
    if p.block_pool.exists():
        return pd.read_parquet(p.block_pool, columns=cols)
    files = sorted(p.attribution.glob("blocks_*.parquet"))
    if not files:
        raise FileNotFoundError(f"No attribution parquet files in {p.attribution} or {p.block_pool}")
    return pd.concat([pd.read_parquet(f, columns=cols) for f in files], ignore_index=True).sort_values("height")


def main() -> int:
    ap = argparse.ArgumentParser(description="Rebuild metrics/pool_facts.json from attribution.")
    add_path_args(ap)
    a = ap.parse_args()
    p = resolve_paths(a.data_root, a.lake_dir, a.chain_parts)
    registry = json.loads(p.enriched_registry.read_text(encoding="utf-8"))
    slug_to_name = json.loads((p.registry / "lookup_slug_to_name.json").read_text(encoding="utf-8"))
    df = load_attribution_cols(p, ["height", "time", "pool", "host_pool", "method"])
    facts = build_pool_facts(df, registry, slug_to_name)
    out = p.metrics / "pool_facts.json"
    write_pool_facts(facts, out)
    print(f"{out}: {len(facts['pools'])} pools, tip {facts['tip_height']:,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
