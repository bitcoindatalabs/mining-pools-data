#!/usr/bin/env python3
"""Validate registry/pool_profiles.json against schema, metrics/pool_facts.json, and registry/lookup_slug_to_name.json.

  python3 scripts/validate_pool_profiles.py                          # check only (fails on a missing profile)
  python3 scripts/validate_pool_profiles.py --add-missing            # nightly: add minimal profiles, then check
  python3 scripts/validate_pool_profiles.py --add-missing --dry-run  # say what would be added; write nothing

--add-missing (2026-12-02): a pool that appears in an upstream list (mempool, bitcoin-data) or our supplement and
mines a block has no profile yet. On 2026-11-29 that was 2Miners, and the missing profile stopped the whole nightly
update for three days. With --add-missing such a pool gets a "minimal" profile built only from the list entries
that name it (name, website, and one cited source per list, the same form as the other minimal profiles), and the
run report (--report-out, default <lake>/runs/pool_profiles_run.json) lists it for the ops alert. Details
(operator, country, description) are still added by hand. A slug that no list entry names cannot be cited, gets no
profile and still fails the run.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from paths import add_path_args, resolve_paths  # noqa: E402

REQUIRED_KEYS = {
    "name", "website", "operator", "country", "launched",
    "former_names", "description", "identification_note", "tier", "sources",
}
UPSTREAM_FILES = {"mempool": "pools-v2.json", "bitcoin-data": "pools.json"}
SUPPLEMENT_URL = "https://github.com/bitcoindatalabs/mining-pools-data/blob/main/sources/pools_supplement.json"
CLAIM_ORDER = ("mempool", "bitcoin-data", "supplement")
NAME_ORDER = ("supplement", "mempool", "bitcoin-data")      # the registry's own precedence


def list_entries(reg: dict) -> dict:
    """slug -> source -> what that list says about it (names, links, mempool ids, tags, payout address count)."""
    out: dict = {}

    def add(e, tag=None, address=False):
        if e.get("source") not in CLAIM_ORDER or not e.get("slug"):
            return
        d = out.setdefault(e["slug"], {}).setdefault(
            e["source"], {"names": [], "links": [], "ids": [], "tags": [], "addresses": 0})
        for k, v in (("names", e.get("name")), ("links", e.get("link")), ("ids", e.get("mempool_id")), ("tags", tag)):
            if v not in (None, "") and v not in d[k]:
                d[k].append(v)
        d["addresses"] += bool(address)

    for tag, e in reg.get("coinbase_tags", {}).items():
        add(e, tag=tag)
    for e in reg.get("regexes", []):
        add(e, tag=e.get("pattern"))
    for _addr, e in reg.get("payout_addresses", {}).items():
        add(e, address=True)
    return out


def minimal_profile(slug: str, name: str | None, entries: dict, reg: dict, lock: dict, today: str) -> dict:
    first = lambda key: next((x for s in NAME_ORDER for x in entries.get(s, {}).get(key, [])), None)  # noqa: E731
    website = next((u for s in NAME_ORDER for u in entries.get(s, {}).get("links", [])
                    if str(u).startswith("http")), None)
    sources = []
    for s in CLAIM_ORDER:
        d = entries.get(s)
        if not d:
            continue
        bits = []
        if d["ids"]:
            bits.append(f"id {d['ids'][0]}")
        if d["tags"]:
            tags = ", ".join(f"'{t}'" for t in d["tags"][:2])
            more = f" and {len(d['tags']) - 2} more" if len(d["tags"]) > 2 else ""
            bits.append(f"coinbase tag{'s' if len(d['tags']) > 1 else ''} {tags}{more}")
        if d["addresses"]:
            bits.append(f"{d['addresses']} payout address{'es' if d['addresses'] > 1 else ''}")
        link = next((u for u in d["links"] if str(u).startswith("http")), None)
        claim = (f"Listed as '{d['names'][0] if d['names'] else name}'" + (f" ({', '.join(bits)})" if bits else "")
                 + (f" with website {link}" if link else ""))
        if s == "supplement":
            url, accessed = SUPPLEMENT_URL, today
        else:
            pin = reg["sources"][s]
            url = f"https://github.com/{pin['repo']}/blob/{pin['sha']}/{UPSTREAM_FILES[s]}"
            accessed = str(lock["sources"][s].get("fetched_at") or today)[:10]
        sources.append({"claim": claim, "url": url, "accessed": accessed})
    return {"name": name or first("names") or slug, "website": website, "operator": None, "country": None,
            "launched": None, "former_names": [], "description": None, "identification_note": None,
            "tier": "minimal", "sources": sources}


def add_missing(p, doc: dict, wanted: set[str], slug_to_name: dict) -> tuple[list[dict], list[str]]:
    """Add a minimal profile to doc for each wanted slug that lacks one and that some list entry names."""
    missing = sorted(wanted - set(doc["pools"]))
    if not missing:
        return [], []
    reg = json.loads(p.enriched_registry.read_text(encoding="utf-8"))
    lock = json.loads(p.lock_file.read_text(encoding="utf-8"))
    entries = list_entries(reg)
    today = date.today().isoformat()
    added, uncitable = [], []
    for slug in missing:
        if slug not in entries:
            uncitable.append(slug)
            continue
        prof = minimal_profile(slug, slug_to_name.get(slug), entries[slug], reg, lock, today)
        doc["pools"][slug] = prof
        added.append({"slug": slug, "name": prof["name"], "website": prof["website"],
                      "listed_in": [s for s in CLAIM_ORDER if s in entries[slug]]})
    if added:
        doc["pools"] = dict(sorted(doc["pools"].items()))
        doc["updated"] = today
    return added, uncitable


def main() -> int:
    ap = argparse.ArgumentParser(description="Validate registry/pool_profiles.json.")
    add_path_args(ap)
    ap.add_argument("--add-missing", action="store_true",
                    help="add a minimal, cited profile for each listed pool that has none, then validate")
    ap.add_argument("--dry-run", action="store_true", help="with --add-missing: validate the result, write no profile")
    ap.add_argument("--report-out", default=None,
                    help="with --add-missing: run report path (default <lake>/runs/pool_profiles_run.json)")
    a = ap.parse_args()
    p = resolve_paths(a.data_root, a.lake_dir, a.chain_parts)

    prof_path = p.registry / "pool_profiles.json"
    raw = prof_path.read_text(encoding="utf-8")
    doc = json.loads(raw)
    assert doc.get("schema_version") == 1, f"Bad schema_version: {doc.get('schema_version')}"
    assert isinstance(doc.get("updated"), str) and doc["updated"], "Missing updated date"
    pools = doc.get("pools")
    assert isinstance(pools, dict) and pools, "Missing pools dict"

    facts = json.loads((p.metrics / "pool_facts.json").read_text(encoding="utf-8"))["pools"]
    slug_to_name = json.loads((p.registry / "lookup_slug_to_name.json").read_text(encoding="utf-8"))

    added: list[dict] = []
    if a.add_missing:
        added, uncitable = add_missing(p, doc, set(facts) | set(slug_to_name), slug_to_name)
        pools = doc["pools"]
        for x in added:
            print(f"{'would add' if a.dry_run else 'added'} minimal profile: {x['slug']} ({x['name']}; "
                  f"listed in {', '.join(x['listed_in'])})")
        report = {"run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "dry_run": a.dry_run,
                  "added": added, "uncitable": uncitable}
        out = Path(a.report_out) if a.report_out else p.runs_dir / "pool_profiles_run.json"
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    missing_facts = sorted(set(facts) - set(pools))
    missing_lookup = sorted(set(slug_to_name) - set(pools))
    assert not missing_facts, (f"Slugs in pool_facts missing profile: {missing_facts}"
                               + ("" if a.add_missing else " (--add-missing adds minimal profiles for listed pools)"))
    assert not missing_lookup, f"Slugs in lookup_slug_to_name missing profile: {missing_lookup}"
    assert "unknown" in pools, "Missing 'unknown' profile"

    for slug, prof in pools.items():
        extra = set(prof) - REQUIRED_KEYS
        miss = REQUIRED_KEYS - set(prof)
        assert not extra and not miss, f"{slug}: bad keys miss={miss} extra={extra}"
        assert isinstance(prof["name"], str) and prof["name"], f"{slug}: invalid name"
        assert isinstance(prof["former_names"], list), f"{slug}: former_names must be list"
        assert prof["tier"] in ("detailed", "minimal"), f"{slug}: invalid tier {prof['tier']}"
        srcs = prof["sources"]
        assert isinstance(srcs, list) and len(srcs) >= 1, f"{slug}: at least 1 source required"
        for i, s in enumerate(srcs):
            assert isinstance(s.get("claim"), str) and s["claim"].strip(), f"{slug}.sources[{i}]: empty claim"
            assert isinstance(s.get("url"), str) and s["url"].startswith("http"), f"{slug}.sources[{i}]: bad url"
            assert isinstance(s.get("accessed"), str) and len(s["accessed"]) == 10, f"{slug}.sources[{i}]: bad accessed date"
        if prof["tier"] == "detailed":
            assert isinstance(prof["description"], str) and prof["description"].strip(), f"{slug}: detailed profile missing description"

    assert not (p.registry / "pools_info.json").exists(), "Legacy pools_info.json must not exist in registry/"

    if added and not a.dry_run:
        prof_path.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"OK: validated {len(pools)} pool profiles ({sum(1 for x in pools.values() if x['tier']=='detailed')} detailed, {sum(1 for x in pools.values() if x['tier']=='minimal')} minimal)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
