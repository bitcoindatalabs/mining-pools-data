"""resolve_blocks.py

Labels every block in `<lake-dir>/coinbase_blocks.parquet` using `pool_resolver.py` and writes:
  - <lake-dir>/block_pool.parquet               all resolved heights (11 columns + schema metadata)
  - <lake-dir>/registry/<registry_version>.json archived registry snapshot
  - attribution/blocks_<YYYY>.parquet           yearly UTC slices of the same attribution columns
  - metrics/pool_facts.json                     per-pool summary + evidence notes
  - status/cooccurrence_scripts.json            co-occurrence evidence
  - status/tag_payout_pairs.json                tag != payout pair audit
  - status/relabel_log.json                     appended transition log when existing labels change
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from multiprocessing import get_context
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_pools_lookup import build as build_registry  # noqa: E402
from paths import RepoPaths, add_path_args, resolve_paths  # noqa: E402
from pool_facts import build_pool_facts, write_pool_facts  # noqa: E402
from pool_resolver import PoolResolver, script_to_addr  # noqa: E402

JLOPP_MAX_HEIGHT = 869_305
RELABEL_LOG_KEEP = 200
MAX_RANGES = 5000

COLUMNS = [
    "height", "time", "pool_slug", "method", "coinbase_tag",
    "jlopp_slug", "tag_slug", "payout_slug", "generic_slug", "pool", "host_pool",
]
DICT_COLS = [
    "pool_slug", "method", "coinbase_tag", "jlopp_slug",
    "tag_slug", "payout_slug", "generic_slug", "pool", "host_pool",
]
IDENTIFIED = ("tag", "regex", "payout")

_RESOLVER = None


def _init(registry, cooccurrence=None):
    global _RESOLVER
    _RESOLVER = PoolResolver(registry, cooccurrence)


def _resolve_chunk(args):
    heights, times, sigs, payouts, jlopp = args
    out = []
    for h, t, sig, pay, jl in zip(heights, times, sigs, payouts, jlopp):
        a = _RESOLVER.resolve(sig, pay, jl)
        out.append((h, t, a.slug, a.method, a.tag, _RESOLVER.slug(jl) if jl else None, a.tag_slug, a.payout_slug,
                    a.generic_slug, a.pool, a.slug))
    return out


def load_jlopp(jlopp_csv: Path) -> pd.Series:
    jl = pd.read_csv(jlopp_csv, usecols=["height", "pool_slug"], dtype={"height": "int64", "pool_slug": "str"})
    jl = jl[jl["height"] <= JLOPP_MAX_HEIGHT]
    jl = jl.drop_duplicates(subset=["height", "pool_slug"])
    if jl["height"].duplicated().any():
        raise ValueError(f"{jlopp_csv} has conflicting labels for one height")
    return jl.set_index("height")["pool_slug"].fillna("unknown")


def resolve(cb: pd.DataFrame, registry: dict, workers: int, cooccurrence=None, jlopp=None,
            jlopp_csv: Path | None = None) -> pd.DataFrame:
    if jlopp is None:
        jl = load_jlopp(jlopp_csv) if jlopp_csv is not None else pd.Series(dtype="object")
        jlopp = cb["height"].map(jl).where(lambda s: s.notna(), None).tolist()
    n = len(cb)
    step = max(1, -(-n // (workers * 8)))
    chunks = [(cb["height"].iloc[i:i + step].tolist(), cb["time"].iloc[i:i + step].tolist(),
               cb["scriptsig"].iloc[i:i + step].tolist(), cb["payout_scripts"].iloc[i:i + step].tolist(),
               jlopp[i:i + step]) for i in range(0, n, step)]
    rows = []
    if workers > 1 and n > 5000:
        with get_context("fork").Pool(workers, initializer=_init, initargs=(registry, cooccurrence)) as pool:
            for part in pool.imap(_resolve_chunk, chunks):
                rows.extend(part)
    else:
        _init(registry, cooccurrence)
        for c in chunks:
            rows.extend(_resolve_chunk(c))
    return pd.DataFrame(rows, columns=COLUMNS)


def first_scripts(cb: pd.DataFrame) -> pd.Series:
    return pd.Series([bytes(x[0]).hex() if x is not None and len(x) else None for x in cb["payout_scripts"]],
                     index=cb["height"].to_numpy())


def cooccurrence_table(df: pd.DataFrame, s0: pd.Series, registry: dict):
    cfg = registry.get("cooccurrence") or {}
    min_n, min_share = int(cfg.get("min_identified_blocks", 10)), float(cfg.get("min_share", 1.0))
    p2m = set(registry.get("payout_to_miners_slugs", []))
    d = pd.DataFrame({"height": df["height"].to_numpy(), "host": df["host_pool"].to_numpy(),
                      "method": df["method"].to_numpy(), "s0": s0.reindex(df["height"].to_numpy()).to_numpy()})
    d = d[d["s0"].notna()]
    ident = d[d["method"].isin(IDENTIFIED)]
    cand = d[d["method"].isin(("cooccurrence", "generic", "unknown"))]
    cand_scripts = set(cand["s0"])
    ident = ident[ident["s0"].isin(cand_scripts)]
    table, evidence, near = {}, [], []
    for s, g in ident.groupby("s0", sort=True):
        n = len(g)
        vc = g["host"].value_counts()
        top, share = vc.index[0], float(vc.iloc[0] / n)
        if n < min_n:
            continue
        unl = cand[cand["s0"] == s]
        if share < min_share or set(vc.index) & p2m:
            if share >= 0.9:
                near.append({"script": s, "address": script_to_addr(bytes.fromhex(s)), "top_pool": top,
                             "share": round(share, 4), "identified_blocks": int(n),
                             "hosts": {k: int(v) for k, v in vc.items()},
                             "would_label_blocks": int(len(unl)),
                             "why_not": "payout-to-miners pool" if set(vc.index) & p2m else "share below min_share"})
            continue
        table[s] = top
        evidence.append({"script": s, "address": script_to_addr(bytes.fromhex(s)), "pool": top,
                         "identified_blocks": int(n),
                         "identified_methods": {k: int(v) for k, v in g["method"].value_counts().items()},
                         "identified_heights": [int(g["height"].min()), int(g["height"].max())],
                         "labelled_blocks": int(len(unl)),
                         "labelled_heights": [int(unl["height"].min()), int(unl["height"].max())]})
    evidence.sort(key=lambda e: (-e["labelled_blocks"], e["script"]))
    near.sort(key=lambda e: (-e["would_label_blocks"], e["script"]))
    return table, evidence, near


def label_blocks(base: pd.DataFrame, cb: pd.DataFrame, registry: dict, workers: int):
    s0 = first_scripts(cb)
    reverted = base["method"] == "cooccurrence"
    if reverted.any():
        base = base.copy()
        gen = base["generic_slug"].notna() & reverted
        base.loc[reverted, ["method", "coinbase_tag"]] = ["unknown", None]
        base.loc[reverted, ["pool", "host_pool", "pool_slug"]] = "unknown"
        base.loc[gen, "method"] = "generic"
        for c in ("pool", "host_pool", "pool_slug"):
            base.loc[gen, c] = base.loc[gen, "generic_slug"]
    table, evidence, near = cooccurrence_table(base, s0, registry)
    s0_rows = s0.reindex(base["height"].to_numpy()).to_numpy()
    redo = (base["method"].isin(("generic", "unknown")) & pd.Series(s0_rows, index=base.index).isin(table)) | reverted
    if redo.any():
        sub = cb.set_index("height").loc[base.loc[redo, "height"].to_numpy()].reset_index()
        jl = base.loc[redo, "jlopp_slug"].where(lambda s: s.notna(), None).tolist()
        new = resolve(sub, registry, 1, cooccurrence=table, jlopp=jl)
        new.index = base.index[redo]
        base = base.copy()
        base.loc[redo, COLUMNS] = new[COLUMNS]
    cfg = registry.get("cooccurrence") or {}
    lab = base[base["method"] == "cooccurrence"]
    era = pd.cut(lab["height"], [-1, 299_999, 419_999, 799_999, 10**9],
                 labels=["0-299,999", "300,000-419,999", "420,000-799,999", "800,000+"])
    ev = {"registry_version": registry["registry_version"],
          "rule": {"min_identified_blocks": int(cfg.get("min_identified_blocks", 10)),
                   "min_share": float(cfg.get("min_share", 1.0)),
                   "evidence_methods": list(IDENTIFIED),
                   "excluded": "scripts with identified blocks from payout_to_miners_slugs pools"},
          "tip_height": int(base["height"].max()),
          "labelled_blocks": int(len(lab)),
          "labelled_by_pool": {k: int(v) for k, v in lab["pool"].value_counts().items()},
          "labelled_by_range": {str(k): int(v) for k, v in era.value_counts(sort=False).items()},
          "scripts": evidence, "near_misses": near}
    return base, ev


def pairs_status(df: pd.DataFrame, registry: dict) -> dict:
    r = PoolResolver(registry)
    x = df[df["tag_slug"].notna() & df["payout_slug"].notna() & (df["tag_slug"] != df["payout_slug"])]
    rows = []
    for (a, b), g in x.groupby(["tag_slug", "payout_slug"], sort=True):
        dec = r.pair_decision(a, b)
        if dec is None and a in r.payout_to_miners:
            dec = "tag (payout_to_miners, undecided)"
        rows.append({"tag_slug": a, "payout_slug": b, "decision": dec or "undecided", "blocks": int(len(g)),
                     "heights": [int(g["height"].min()), int(g["height"].max())],
                     "dates": [str(pd.to_datetime(g["time"].min(), unit="s").date()),
                               str(pd.to_datetime(g["time"].max(), unit="s").date())],
                     "labels": {f"{p}@{h}": int(n) for (p, h), n in g.groupby(["pool", "host_pool"]).size().items()}})
    rows.sort(key=lambda e: (-e["blocks"], e["tag_slug"], e["payout_slug"]))
    return {"registry_version": registry["registry_version"], "tip_height": int(df["height"].max()),
            "undecided": [f"{e['tag_slug']}->{e['payout_slug']}" for e in rows if e["decision"] == "undecided"],
            "pairs": rows}


def write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def height_ranges(heights) -> list:
    out = []
    for h in sorted(int(x) for x in heights):
        if out and isinstance(out[-1], list) and out[-1][1] == h - 1:
            out[-1][1] = h
        elif out and isinstance(out[-1], int) and out[-1] == h - 1:
            out[-1] = [out[-1], h]
        else:
            out.append(h)
    return out


def _transitions(m: pd.DataFrame, col: str) -> list:
    ch = m[m[f"{col}_old"] != m[f"{col}_new"]]
    out = []
    for (a, b), g in ch.groupby([f"{col}_old", f"{col}_new"]):
        r = height_ranges(g["height"])
        t = {"from": a, "to": b, "blocks": int(len(g)), "methods": g["method"].value_counts().to_dict(),
             "heights": r[:MAX_RANGES]}
        if len(r) > MAX_RANGES:
            t["heights_truncated"] = True
        out.append(t)
    out.sort(key=lambda t: (-t["blocks"], t["from"], t["to"]))
    return out


def _labels(df: pd.DataFrame) -> pd.DataFrame:
    host = df["host_pool"] if "host_pool" in df else df["pool_slug"]
    pool = df["pool"] if "pool" in df else host
    out = pd.DataFrame({"height": df["height"].to_numpy(), "host_pool": host.to_numpy(), "pool": pool.to_numpy()})
    if "method" in df:
        out["method"] = df["method"].to_numpy()
    return out


def summarise_relabels(prev: pd.DataFrame, new: pd.DataFrame) -> dict:
    m = _labels(prev).drop(columns=["method"], errors="ignore").merge(_labels(new), on="height",
                                                                       suffixes=("_old", "_new"))
    return {"blocks_compared": int(len(m)),
            "blocks_changed": int((m["host_pool_old"] != m["host_pool_new"]).sum()),
            "pool_changed": int((m["pool_old"] != m["pool_new"]).sum()),
            "unknown_before": int((m["host_pool_old"] == "unknown").sum()),
            "unknown_after": int((m["host_pool_new"] == "unknown").sum()),
            "transitions": _transitions(m, "host_pool"), "pool_transitions": _transitions(m, "pool")}


def append_relabel_log(relabel_log: Path, entry: dict) -> None:
    log = {"runs": []}
    if relabel_log.exists():
        log = json.loads(relabel_log.read_text(encoding="utf-8"))
    log["runs"] = (log.get("runs", []) + [entry])[-RELABEL_LOG_KEEP:]
    relabel_log.parent.mkdir(parents=True, exist_ok=True)
    tmp = relabel_log.with_name(relabel_log.name + ".tmp")
    tmp.write_text(json.dumps(log, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, relabel_log)


def _to_arrow(df: pd.DataFrame, registry: dict) -> pa.Table:
    clean = df[COLUMNS].astype({"height": "int32", "time": "int64"}).reset_index(drop=True)
    table = pa.Table.from_pandas(clean, preserve_index=False)
    meta = dict(table.schema.metadata or {})
    meta[b"registry_version"] = registry["registry_version"].encode()
    meta[b"sources"] = json.dumps(registry["sources"]).encode()
    return table.replace_schema_metadata(meta)


def write_parquet_atomic(path: Path, df: pd.DataFrame, registry: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp.parquet")
    pq.write_table(_to_arrow(df, registry), tmp, compression="zstd", use_dictionary=DICT_COLS)
    os.replace(tmp, path)


def write_yearly_attribution(df: pd.DataFrame, registry: dict, out_dir: Path, force_rewrite: bool = False) -> list[int]:
    """Write public attribution/blocks_<YYYY>.parquet cleanly per UTC year; skip unchanged years."""
    out_dir.mkdir(parents=True, exist_ok=True)
    years = pd.to_datetime(df["time"], unit="s", utc=True).dt.year
    version_b = registry["registry_version"].encode()
    written = []
    for yr, part in df.groupby(years, sort=True):
        yr = int(yr)
        part = part.sort_values("height").reset_index(drop=True)
        path = out_dir / f"blocks_{yr}.parquet"
        if path.exists() and not force_rewrite:
            meta = pq.read_schema(path).metadata or {}
            if meta.get(b"registry_version") == version_b:
                old = pq.read_table(path).to_pandas()
                if len(old) == len(part) and old.equals(part[COLUMNS]):
                    continue
        write_parquet_atomic(path, part, registry)
        written.append(yr)
    return written


def main() -> int:
    ap = argparse.ArgumentParser(description="Resolve coinbase blocks into lake and yearly public attribution.")
    add_path_args(ap)
    ap.add_argument("--full", action="store_true", help="re-resolve every block")
    ap.add_argument("--workers", type=int, default=min(8, os.cpu_count() or 1))
    ap.add_argument("--max-height", type=int, default=None, help="optional upper block height limit")
    ap.add_argument("--jlopp-csv", default=None, help="override frozen jlopp blocks.csv path")
    a = ap.parse_args()

    p = resolve_paths(a.data_root, a.lake_dir, a.chain_parts)
    if not p.coinbase_blocks.exists():
        print(f"ERROR: {p.coinbase_blocks} missing; run scripts/extract_coinbase.py first", file=sys.stderr)
        return 1
    jlopp_csv = Path(a.jlopp_csv).resolve() if a.jlopp_csv else p.jlopp_csv
    if not jlopp_csv.exists():
        alt = p.sources / "blocks.csv"
        if alt.exists():
            jlopp_csv = alt
        else:
            print(f"ERROR: frozen jlopp blocks.csv missing ({jlopp_csv})", file=sys.stderr)
            return 1

    registry, slug_to_name, *_ = build_registry(paths=p)
    version = registry["registry_version"]
    cb = pd.read_parquet(p.coinbase_blocks)
    if a.max_height is not None:
        cb = cb[cb["height"] <= a.max_height].reset_index(drop=True)
    if cb.empty:
        print("ERROR: coinbase_blocks.parquet is empty", file=sys.stderr)
        return 1

    old = None
    old_meta = (pq.read_schema(p.block_pool).metadata or {}) if p.block_pool.exists() else {}
    old_version = old_meta.get(b"registry_version", b"").decode() or None
    prev = pd.read_parquet(p.block_pool) if p.block_pool.exists() else None
    if prev is not None:
        if a.max_height is not None:
            prev = prev[prev["height"] <= a.max_height].reset_index(drop=True)
        if old_version == version and not a.full and {"pool", "host_pool"} <= set(prev.columns):
            old = prev
        else:
            print(f"registry_version {old_version} -> {version}{' (--full)' if a.full else ''}; re-resolving every block")

    todo = cb if old is None else cb[cb["height"] > old["height"].max()]
    t0 = time.time()
    print(f"Resolving {len(todo):,} blocks (registry {version}) ...")
    new = resolve(todo, registry, a.workers, jlopp_csv=jlopp_csv) if len(todo) else pd.DataFrame(columns=COLUMNS)
    df = new if old is None else pd.concat([old[COLUMNS], new], ignore_index=True)
    df = df.sort_values("height").reset_index(drop=True)
    h = df["height"].to_numpy()
    if h[0] != 0 or not (h[1:] - h[:-1] == 1).all():
        print("ERROR: attribution heights are not contiguous from 0; refusing to write", file=sys.stderr)
        return 1

    df, cooc = label_blocks(df, cb[cb["height"] <= h[-1]], registry, a.workers)
    df["pool_slug"] = df["host_pool"]

    write_parquet_atomic(p.block_pool, df, registry)
    written_years = write_yearly_attribution(df, registry, p.attribution, force_rewrite=a.full)
    cooc_path = p.status / "cooccurrence_scripts.json"
    pairs_path = p.status / "tag_payout_pairs.json"
    relabel_path = p.status / "relabel_log.json"
    write_json(cooc_path, cooc)
    pairs = pairs_status(df, registry)
    write_json(pairs_path, pairs)
    print(f"  co-occurrence: {cooc['labelled_blocks']:,} blocks from {len(cooc['scripts'])} scripts "
          f"{cooc['labelled_by_range']}; tag != payout pairs: {len(pairs['pairs'])}, undecided "
          f"{pairs['undecided'] or 'none'}")
    print(f"  yearly attribution: wrote {len(written_years)} year file(s): {written_years or 'none changed'}")

    rel_summary = None
    if prev is not None and not prev.empty:
        rel = summarise_relabels(prev, df)
        if old_version != version or rel["blocks_changed"] or rel["pool_changed"]:
            old_sources = json.loads(old_meta.get(b"sources", b"{}") or b"{}")
            entry = {
                "run_at": pd.Timestamp.now(tz="UTC").isoformat(timespec="seconds"),
                "registry_version_old": old_version, "registry_version_new": version,
                "sources_old": {k: v.get("sha") or v.get("md5") for k, v in old_sources.items()},
                "sources_new": {k: v.get("sha") or v.get("md5") for k, v in registry["sources"].items()},
                **rel,
            }
            append_relabel_log(relabel_path, entry)
            rel_summary = rel
            print(f"  relabelled {rel['blocks_changed']:,} of {rel['blocks_compared']:,} blocks' host_pool and "
                  f"{rel['pool_changed']:,} blocks' pool")

    facts = build_pool_facts(df, registry, slug_to_name)
    facts_path = p.metrics / "pool_facts.json"
    write_pool_facts(facts, facts_path)

    run_manifest = {
        "run_at": pd.Timestamp.now(tz="UTC").isoformat(timespec="seconds"),
        "registry_version": version,
        "blocks": int(len(df)),
        "tip_height": int(h[-1]),
        "years_written": written_years,
        "methods": {k: int(v) for k, v in df["method"].value_counts().items()},
        "relabelled": rel_summary is not None,
    }
    write_json(p.runs_dir / "resolve_run.json", run_manifest)
    print(f"  {p.block_pool}: {len(df):,} blocks (0-{h[-1]:,}) in {time.time() - t0:.0f}s; methods {run_manifest['methods']}")
    print(f"  {facts_path}: {len(facts['pools'])} pools")
    return 0


if __name__ == "__main__":
    sys.exit(main())
