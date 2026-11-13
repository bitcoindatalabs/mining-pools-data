"""build_pools_lookup.py

Merges the pinned upstream pool lists (`sources/pools.json`, `sources/mempool-pools-v2.json`)
with curated additions (`sources/pools_supplement.json`) into the versioned registry under `registry/`:
  - registry/pools_enriched.json      the registry pool_resolver.PoolResolver reads
  - registry/pool_conflicts.json      tags / addresses that two sources give to different pools
  - registry/lookup_slug_to_name.json slug -> display name
  - registry/pool_types.json          slug -> "solo" | "pool"
and archives `registry/<registry_version>.json` in the mining lake when present.

Precedence: supplement > mempool > bitcoin-data.
registry_version = first 16 hex chars of sha256(RESOLVER_VERSION, lock sources' sha+md5, supplement md5).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from paths import RepoPaths, add_path_args, resolve_paths  # noqa: E402
from pool_resolver import RESOLVER_VERSION, to_slug, apply_alias, addr_to_script, regex_problem  # noqa: E402

SOURCE_RANK = {"supplement": 0, "mempool": 1, "bitcoin-data": 2}


def _clean(d: dict) -> dict:
    return {k: v for k, v in (d or {}).items() if not k.startswith("_comment")}


def _write_json_atomic(path: Path, obj: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def registry_version(lock: dict, supplement_bytes: bytes) -> str:
    h = hashlib.sha256(f"resolver:{RESOLVER_VERSION};".encode())
    for name in sorted(lock["sources"]):
        s = lock["sources"][name]
        h.update(f"{name}:{s['sha']}:{s['md5']};".encode())
    h.update(hashlib.md5(supplement_bytes).hexdigest().encode())
    return h.hexdigest()[:16]


def _resolve_lock_file(p: RepoPaths, local_rel: str) -> Path:
    cand = Path(local_rel)
    if cand.is_absolute():
        return cand
    direct = p.data_root / cand
    if direct.exists():
        return direct
    return p.sources / cand.name


def build(write: bool = True, lock: dict | None = None, quiet: bool = False, paths: RepoPaths | None = None):
    """Merge pinned sources + curated supplement into one versioned registry."""
    p = paths or resolve_paths()
    lock = lock if lock is not None else json.loads(p.lock_file.read_text(encoding="utf-8"))
    sup_bytes = p.supplement_file.read_bytes()
    supplement = json.loads(sup_bytes)
    aliases = _clean(supplement.get("slug_aliases"))

    def slug_of(name: str) -> str:
        return apply_alias(to_slug(name), aliases)

    tag_cands, addr_cands, names = [], [], {}
    name_rank = {"supplement": 0, "bitcoin-data": 1, "mempool": 2}

    def note_name(slug, name, source):
        cur = names.get(slug)
        if cur is None or name_rank[source] < cur[1]:
            names[slug] = (name, name_rank[source])

    bd = json.loads(_resolve_lock_file(p, lock["sources"]["bitcoin-data"]["local"]).read_text(encoding="utf-8"))
    rejected_tags = []
    for tag, info in bd.get("coinbase_tags", {}).items():
        s = slug_of(info["name"])
        if not tag.strip():
            rejected_tags.append({"tag": tag, "slug": s, "source": "bitcoin-data", "error": "empty tag"})
            continue
        tag_cands.append({"text": tag, "kind": "tag", "slug": s, "name": info["name"], "link": info.get("link", ""),
                          "source": "bitcoin-data"})
        note_name(s, info["name"], "bitcoin-data")
    for addr, info in bd.get("payout_addresses", {}).items():
        s = slug_of(info["name"])
        addr_cands.append({"addr": addr, "slug": s, "name": info["name"], "link": info.get("link", ""),
                           "source": "bitcoin-data"})
        note_name(s, info["name"], "bitcoin-data")

    mp = json.loads(_resolve_lock_file(p, lock["sources"]["mempool"]["local"]).read_text(encoding="utf-8"))
    for pool in mp:
        s = slug_of(pool["name"])
        note_name(s, pool["name"], "mempool")
        for pat in pool.get("tags", pool.get("regexes", [])):
            tag_cands.append({"text": pat, "kind": "regex", "slug": s, "name": pool["name"],
                              "link": pool.get("link", ""), "source": "mempool", "mempool_id": pool.get("id")})
        for addr in pool.get("addresses", []):
            addr_cands.append({"addr": addr, "slug": s, "name": pool["name"], "link": pool.get("link", ""),
                               "source": "mempool"})

    for tag, info in _clean(supplement.get("coinbase_tags")).items():
        s = slug_of(info["name"])
        tag_cands.append({"text": tag, "kind": "tag", "slug": s, "name": info["name"], "link": info.get("link", ""),
                          "source": "supplement", "cite": info.get("source", "")})
        note_name(s, info["name"], "supplement")
    for r in supplement.get("regexes", []):
        s = slug_of(r["name"])
        tag_cands.append({"text": r["pattern"], "kind": "regex", "slug": s, "name": r["name"],
                          "link": r.get("link", ""), "source": "supplement", "cite": r.get("source", "")})
        note_name(s, r["name"], "supplement")
    for addr, info in _clean(supplement.get("payout_addresses")).items():
        s = slug_of(info["name"])
        addr_cands.append({"addr": addr, "slug": s, "name": info["name"], "link": info.get("link", ""),
                           "source": "supplement", "cite": info.get("source", "")})
        note_name(s, info["name"], "supplement")
    for slug, name in _clean(supplement.get("display_names")).items():
        names[slug] = (name, -1)

    conflicts = []
    by_text: dict = {}
    for c in tag_cands:
        by_text.setdefault(c["text"], []).append(c)
    kept_tags = []
    for text, cs in by_text.items():
        winner = min(cs, key=lambda c: SOURCE_RANK[c["source"]])
        if len({c["slug"] for c in cs}) > 1:
            conflicts.append({"kind": "tag", "key": text, "winner": winner["slug"], "winner_source": winner["source"],
                              "candidates": [{"source": c["source"], "slug": c["slug"], "name": c["name"]}
                                             for c in cs]})
            cs = [c for c in cs if c["slug"] == winner["slug"]]
        kept_tags.extend(cs)

    addrs, by_addr = {}, {}
    for c in addr_cands:
        by_addr.setdefault(c["addr"], []).append(c)
    for addr, cs in by_addr.items():
        winner = min(cs, key=lambda c: SOURCE_RANK[c["source"]])
        if len({c["slug"] for c in cs}) > 1:
            conflicts.append({"kind": "address", "key": addr, "winner": winner["slug"],
                              "winner_source": winner["source"],
                              "candidates": [{"source": c["source"], "slug": c["slug"], "name": c["name"]}
                                             for c in cs]})
        addrs[addr] = winner

    undecoded, rejected, regexes = [], [], []
    for addr, c in addrs.items():
        try:
            addr_to_script(addr)
        except (ValueError, IndexError):
            undecoded.append({"address": addr, "slug": c["slug"], "source": c["source"]})
    for c in kept_tags:
        if c["kind"] != "regex":
            continue
        problem = regex_problem(c["text"])
        if problem:
            rejected.append({"pattern": c["text"], "slug": c["slug"], "source": c["source"], "error": problem})
        else:
            regexes.append(c)

    def entry(c):
        e = {"name": names.get(c["slug"], (c["name"],))[0], "slug": c["slug"], "link": c["link"],
             "source": c["source"]}
        if c.get("cite"):
            e["cite"] = c["cite"]
        return e

    coinbase_tags = {}
    for c in sorted((c for c in kept_tags if c["kind"] == "tag"), key=lambda c: SOURCE_RANK[c["source"]]):
        coinbase_tags.setdefault(c["text"], entry(c))
    supplement_overrides = _clean(supplement.get("supplement_overrides"))
    pool_types = {}
    for _tag, info in _clean(supplement.get("coinbase_tags")).items():
        if info.get("type"):
            pool_types[slug_of(info["name"])] = info["type"]
    pool_types.update(_clean(supplement.get("pool_types")))

    def sl(x):
        return apply_alias(to_slug(x), aliases)

    sub_pools, pair_decisions = [], []
    for e in supplement.get("sub_pools", []):
        sub_pools.append({"slug": sl(e["slug"]), "hosts": [sl(h) for h in e["hosts"]], "evidence": e["evidence"],
                          "source": e["source"], "note": e.get("note")})
    for e in supplement.get("tag_payout_decisions", []):
        if e["label"] not in ("tag", "payout"):
            raise ValueError(f"tag_payout_decisions: label must be 'tag' or 'payout', got {e['label']!r}")
        pair_decisions.append({"tag_slug": sl(e["tag_slug"]), "payout_slugs": [sl(x) for x in e["payout_slugs"]],
                               "label": e["label"], "kind": e.get("kind"), "evidence": e["evidence"],
                               "source": e["source"]})
    seen_pairs = set()
    for e in sub_pools:
        seen_pairs |= {(e["slug"], h) for h in e["hosts"]}
    for e in pair_decisions:
        dup = seen_pairs & {(e["tag_slug"], x) for x in e["payout_slugs"]}
        if dup:
            raise ValueError(f"pair decided twice (sub_pools and tag_payout_decisions): {sorted(dup)}")
        seen_pairs |= {(e["tag_slug"], x) for x in e["payout_slugs"]}
    former_names = {sl(k): v for k, v in _clean(supplement.get("former_names")).items()}
    cooc = supplement.get("cooccurrence") or {}
    cooccurrence = {"min_identified_blocks": int(cooc.get("min_identified_blocks", 10)),
                    "min_share": float(cooc.get("min_share", 1.0))}
    identification_notes = {sl(k): v for k, v in _clean(supplement.get("identification_notes")).items()}
    referenced = {s for pair in seen_pairs for s in pair} | set(former_names) | set(identification_notes)
    unknown_slugs = sorted(s for s in referenced if s not in names)
    if unknown_slugs:
        raise ValueError(f"supplement names slugs that no source defines: {unknown_slugs}")

    version = registry_version(lock, sup_bytes)
    enriched = {
        "registry_version": version,
        "sources": {k: {f: v[f] for f in ("repo", "branch", "sha", "commit_date", "md5")}
                    for k, v in lock["sources"].items()} | {
            "supplement": {"file": "sources/pools_supplement.json", "md5": hashlib.md5(sup_bytes).hexdigest()}},
        "resolver_version": RESOLVER_VERSION,
        "source_rank": SOURCE_RANK,
        "coinbase_tags": dict(sorted(coinbase_tags.items())),
        "regexes": [entry(c) | {"pattern": c["text"], "mempool_id": c.get("mempool_id")}
                    for c in sorted(regexes, key=lambda c: (c.get("mempool_id") or 0, c["text"]))],
        "payout_addresses": {a: entry(c) for a, c in sorted(addrs.items())},
        "slug_aliases": aliases,
        "generic_tags": supplement.get("generic_tags", []),
        "generic_slugs": supplement.get("generic_slugs", []),
        "payout_to_miners_slugs": sorted(set(supplement.get("payout_to_miners_slugs", []))
                                         | {s for s, t in pool_types.items() if t == "solo"}),
        "sub_pools": sub_pools,
        "tag_payout_decisions": pair_decisions,
        "former_names": former_names,
        "cooccurrence": cooccurrence,
        "identification_notes": identification_notes,
        "validation": {"undecoded_addresses": undecoded, "rejected_regexes": rejected,
                       "rejected_tags": rejected_tags},
    }

    slug_to_name = {s: n for s, (n, _r) in names.items()}
    for src, tgt in aliases.items():
        if tgt not in slug_to_name and src in slug_to_name:
            slug_to_name[tgt] = slug_to_name[src]
    for src in aliases:
        slug_to_name.pop(src, None)
    slug_to_name["unknown"] = "Unknown"
    slug_to_name = dict(sorted(slug_to_name.items()))

    if write:
        _write_json_atomic(p.enriched_registry, enriched)
        _write_json_atomic(p.registry / "pool_conflicts.json", {"registry_version": version, "conflicts": conflicts})
        _write_json_atomic(p.registry / "lookup_slug_to_name.json", slug_to_name)
        _write_json_atomic(p.registry / "pool_types.json", dict(sorted(pool_types.items())))
        if p.lake_dir.exists():
            arch = p.lake_registry_dir / f"{version}.json"
            if not arch.exists():
                _write_json_atomic(arch, enriched)
    if not quiet:
        print(f"registry {version}: {len(coinbase_tags)} substring tags, {len(regexes)} regexes, "
              f"{len(addrs)} payout addresses ({len(undecoded)} not mainnet-decodable), "
              f"{len(rejected)} rejected regexes, {len(conflicts)} conflicts, {len(slug_to_name)} slugs")

    return enriched, slug_to_name, aliases, supplement_overrides, pool_types, conflicts


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Build merged pool registry.")
    add_path_args(ap)
    args = ap.parse_args()
    build(paths=resolve_paths(args.data_root, args.lake_dir, args.chain_parts))
