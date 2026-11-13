#!/usr/bin/env python3
"""Validate registry/pool_profiles.json against schema, metrics/pool_facts.json, and registry/lookup_slug_to_name.json."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from paths import add_path_args, resolve_paths  # noqa: E402

REQUIRED_KEYS = {
    "name", "website", "operator", "country", "launched",
    "former_names", "description", "identification_note", "tier", "sources",
}


def main() -> int:
    ap = argparse.ArgumentParser(description="Validate registry/pool_profiles.json.")
    add_path_args(ap)
    a = ap.parse_args()
    p = resolve_paths(a.data_root, a.lake_dir, a.chain_parts)

    doc = json.loads((p.registry / "pool_profiles.json").read_text(encoding="utf-8"))
    assert doc.get("schema_version") == 1, f"Bad schema_version: {doc.get('schema_version')}"
    assert isinstance(doc.get("updated"), str) and doc["updated"], "Missing updated date"
    pools = doc.get("pools")
    assert isinstance(pools, dict) and pools, "Missing pools dict"

    facts = json.loads((p.metrics / "pool_facts.json").read_text(encoding="utf-8"))["pools"]
    slug_to_name = json.loads((p.registry / "lookup_slug_to_name.json").read_text(encoding="utf-8"))

    missing_facts = sorted(set(facts) - set(pools))
    missing_lookup = sorted(set(slug_to_name) - set(pools))
    assert not missing_facts, f"Slugs in pool_facts missing profile: {missing_facts}"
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
    print(f"OK: validated {len(pools)} pool profiles ({sum(1 for x in pools.values() if x['tier']=='detailed')} detailed, {sum(1 for x in pools.values() if x['tier']=='minimal')} minimal)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
