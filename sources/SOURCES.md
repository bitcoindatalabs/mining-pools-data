# Data sources

Where every input in `sources/` and the private mining lake comes from, which version we use, and how it may be used.
Machine-readable pins for the two upstream pool lists are in `sources/pool_sources.lock.json`. The registry built from
them (`registry/pools_enriched.json`) records the same pins and a `registry_version`.

## Pool lists (refreshed)

| File | Upstream | Branch | Commit (pinned) | Commit date | Licence |
|---|---|---|---|---|---|
| `sources/pools.json` | [bitcoin-data/mining-pools](https://github.com/bitcoin-data/mining-pools) (0xB10C and contributors) | `generated` | `0158b59ac47ac1b6f1df2704c98f2576f6d5391d` | 2026-06-30 | MIT |
| `sources/mempool-pools-v2.json` | [mempool/mining-pools](https://github.com/mempool/mining-pools) (the list behind mempool.space) | `master` | `d2ddbfa37da1d260225b74db04f939871f78e17b` | 2026-11-12 | MIT |

Both files are the exact upstream bytes at the pinned commit (`md5` in `pool_sources.lock.json`), first fetched 2026-11-12
and refreshed daily by `scripts/refresh_pool_sources.py`: it pins the newest commit that changed the file, validates
the file, and keeps the last good snapshot if the new one is refused or the fetch fails. Label changes caused by a
new pin are logged in `status/relabel_log.json`.

- **bitcoin-data `pools.json`**: `coinbase_tags` (matched as exact, case-sensitive substrings of the coinbase
  scriptSig) and `payout_addresses`; 174 tags and 201 addresses at the initial pin.
- **mempool `mempool-pools-v2.json`**: a list of pools (`id`, `name`, `addresses`, `tags`, `link`); 172 pools, 207 tags,
  220 addresses at the initial pin. mempool's backend uses each tag as a JavaScript regex with the `i` flag on the
  scriptSig read byte by byte (`backend/src/api/pools-parser.ts` `matchBlockMiner`, mempool/mempool `04c299c`), and
  derives the slug from the name (`name.replace(/[^a-z0-9]/gi, '').toLowerCase()`). We match its tags the same way.
- Both licences are MIT. bitcoin-data: "Copyright (c) 2019-2021 btc.com; Copyright (c) 2021- 0xB10C and
  contributors". mempool: "Copyright (c) 2019 btc.com". Both lists descend from btc.com's original `known-pools`
  list and share its git history up to 2021.

## Our curated additions

`sources/pools_supplement.json`: tags, regexes and payout addresses that neither upstream list has, slug aliases for
renamed pools, `generic_tags` (pool *software* names such as `ckpool`), `payout_to_miners_slugs` (pools whose
coinbase pays miners directly), `sub_pools`, `tag_payout_decisions`, `former_names`, `cooccurrence` thresholds,
`identification_notes`, and pool types. Every entry added since `bdl-060` cites a `source`. Precedence when building
the registry: `supplement > mempool > bitcoin-data`. Conflicts are recorded in `registry/pool_conflicts.json`.

## Historical block labels (frozen, private mining lake)

| File | Upstream | Heights | Status |
|---|---|---|---|
| `/data/bitcoin/data/mining/blocks.csv` | [jlopp/bitcoin-blocks-by-mining-pool](https://github.com/jlopp/bitcoin-blocks-by-mining-pool) | 0 – 869,305 | **Frozen. Not refreshed.** |

- jlopp's dataset stopped at height 869,305 (2024-11-07) and is never re-downloaded. It stays in the private mining
  lake on datalabs rather than in Git; the fallback labels resolved from it are preserved in the `jlopp_slug` column
  of `attribution/blocks_<YYYY>.parquet`.

## Chain primitives (private mining lake, datalabs)

- `/data/bitcoin/data/mining/coinbase_blocks.parquet`: coinbase `scriptSig`, non-`OP_RETURN` payout scripts, and block
  header `hash` (`fixed_size_binary[32]`), extracted incrementally from `/data/bitcoin/data/chain/parts/` by
  `scripts/extract_coinbase.py`.
- `/data/bitcoin/data/mining/block_pool.parquet`: full unsplit attribution table across all heights on datalabs.
