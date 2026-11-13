# Bitcoin Mining Pools Dataset & Pipeline (`mining-pools-data`)

Versioned, source-cited Bitcoin block mining-pool attribution dataset, pool registry, 182 sourced pool profiles,
derived dashboard/forensics metrics, and path-independent MIT Python pipeline.

- **Data License**: [Creative Commons Attribution 4.0 International (CC BY 4.0)](LICENSE) — credit: `"Source: Bitcoin Data Labs (bitcoindatalabs.org)"`.
- **Scripts License**: [MIT License](LICENSE).
- **Upstream Pool Lists**: Pinned byte-exact commits from [`bitcoin-data/mining-pools`](https://github.com/bitcoin-data/mining-pools) and [`mempool/mining-pools`](https://github.com/mempool/mining-pools) (both MIT; upstream copyright notices preserved in `LICENSE` and `sources/SOURCES.md`).
- **Website Consumer**: Static dashboard assets sync into [`bitcoin-mining-pools`](https://github.com/bitcoindatalabs/bitcoin-mining-pools) via `scripts/sync_to_site.py`.

---

## Repository Layout

```
mining-pools-data/
├── LICENSE                        CC BY 4.0 (data) + MIT (scripts & upstream lists)
├── README.md                      Dataset card, schemas, CLI usage
├── sources/                       Pinned upstream pool lists + curated supplement
│   ├── pools.json                 bitcoin-data/mining-pools (generated branch)
│   ├── mempool-pools-v2.json      mempool/mining-pools (master branch)
│   ├── pools_supplement.json      Curated tags, regexes, addresses, aliases, sub-pools, pair decisions
│   ├── pool_sources.lock.json     Pinned commit SHAs + MD5 digests
│   └── SOURCES.md                 Detailed source & license notes
├── registry/                      Merged versioned pool registry & curated profiles
│   ├── pools_enriched.json        Canonical resolver registry (`registry_version`, rules, sub-pools)
│   ├── pool_profiles.json         182 sourced pool profiles (`detailed` and `minimal` tiers)
│   ├── lookup_slug_to_name.json   Canonical slug -> display name mapping
│   ├── pool_conflicts.json        Multi-source conflicts resolved by precedence
│   └── pool_types.json            Known solo / pool classifications
├── attribution/                   Public block-level attribution partitioned by UTC year
│   └── blocks_<YYYY>.parquet      2009..present, ZSTD + dictionary encoded
├── metrics/                       Derived summary tables for site & research
│   ├── pool_facts.json            Per-pool block counts, spans, methods, host/sub-pool breakdown, notes
│   ├── pool_metrics.json          Lifetime & 30-day pool metrics
│   ├── pool_growth.json           Monthly cumulative pool count series
│   └── forensics_data.json        Post-2021 forensics KPIs (strikes, efficiency, empty blocks, signaling)
├── status/                        Daily operational & audit artifacts
│   ├── pool_list_status.json      Upstream source check timestamps & pinned SHAs
│   ├── relabel_log.json           Appended block relabel transition log
│   ├── cooccurrence_scripts.json  Payout-script co-occurrence inference evidence & near misses
│   ├── tag_payout_pairs.json      Tag-vs-payout disagreement audit
│   └── unknown_clusters.json      Rolling window clustering of unattributed blocks
└── scripts/                       Path-independent CLI pipeline (MIT)
    ├── paths.py                   Shared path resolver (--data-root, --lake-dir, --chain-parts)
    ├── refresh_pool_sources.py    Daily pinned upstream refresh + validation
    ├── build_pools_lookup.py      Registry merger (`supplement > mempool > bitcoin-data`)
    ├── extract_coinbase.py        Extracts coinbase inputs/outputs/hashes from local chain lake
    ├── pool_resolver.py           Single deterministic block -> (pool, host_pool, method) engine
    ├── resolve_blocks.py          Full/incremental resolver -> lake + yearly Parquet + status + facts
    ├── pool_facts.py              Rebuilds metrics/pool_facts.json
    ├── update_metrics.py          Rebuilds metrics/pool_metrics.json & metrics/pool_growth.json
    ├── process_forensics.py       Rebuilds metrics/forensics_data.json
    ├── unknown_watch.py           Clusters recent unknown blocks into status/unknown_clusters.json
    ├── validate_pool_profiles.py  Schema & coverage check for registry/pool_profiles.json
    └── sync_to_site.py            Materializes dashboard/data/ artifacts for bitcoin-mining-pools
```

---

## Attribution Methodology & Two-Level Labels

Each block receives two pool labels plus the rule (`method`) that produced them:

- **`pool`**: Most specific mining operator named on the block (e.g. `trustpool`).
- **`host_pool`**: The pool whose template/infrastructure built the block and received the coinbase payout (e.g. `viabtc`); `pool_slug` aliases `host_pool`. Concentration metrics and forensics use `host_pool`.
- **Rule precedence**: `tag` / `regex` (specific coinbase tag or mempool regex, moderated by `sub_pools` and `tag_payout_decisions`) -> `payout` (first non-`OP_RETURN` coinbase payout address) -> `jlopp` (frozen historical fallback, heights `0..869,305`) -> `cooccurrence` (unambiguous payout script shared with >= 10 tag/regex/payout blocks of a non-payout-to-miners host) -> `generic` (pool software tag such as `ckpool`) -> `unknown`.

---

## Parquet Schema (`attribution/blocks_<YYYY>.parquet`)

ZSTD-compressed Parquet partitioned by UTC block-header year (`blocks_2009.parquet` .. current year). Every file stores `registry_version` and `sources` in Parquet schema metadata.

| Column | Arrow Type | Description |
|---|---|---|
| `height` | `int32` | Block height |
| `time` | `int64` | Block header timestamp (Unix seconds UTC) |
| `pool_slug` | `large_string` | Alias of `host_pool` for legacy/Paper 05 compatibility |
| `method` | `large_string` | `tag \| regex \| payout \| jlopp \| cooccurrence \| generic \| unknown` |
| `coinbase_tag` | `large_string` | Matched coinbase tag substring or regex text (nullable) |
| `jlopp_slug` | `large_string` | Normalized frozen `jlopp` fallback slug (nullable) |
| `tag_slug` | `large_string` | Resolved coinbase tag pool slug (nullable) |
| `payout_slug` | `large_string` | Resolved coinbase payout pool slug (nullable) |
| `generic_slug` | `large_string` | Generic pool software slug if matched (nullable) |
| `pool` | `large_string` | Most specific operator slug |
| `host_pool` | `large_string` | Host / coinbase-paid pool slug |

---

## Running the Pipeline

Scripts work from any checkout via CLI flags or environment variables:
- `MINING_POOLS_DATA_DIR` / `--data-root` (default: repo root)
- `MINING_LAKE_DIR` / `--lake-dir` (default: `/data/bitcoin/data/mining`)
- `CHAIN_PARTS_DIR` / `--chain-parts` (default: `/data/bitcoin/data/chain/parts`)

```bash
python3 scripts/refresh_pool_sources.py
python3 scripts/extract_coinbase.py
python3 scripts/resolve_blocks.py
python3 scripts/update_metrics.py
python3 scripts/process_forensics.py
python3 scripts/unknown_watch.py
python3 scripts/validate_pool_profiles.py
python3 scripts/sync_to_site.py --site-dir ../bitcoin-mining-pools
```

## Origin Provenance

Initial dataset, curated pool profiles, supplement rules, and pipeline ported from `bitcoin-mining-pools` branch `agent/bdl-064` (commit `e707c94`).
