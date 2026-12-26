---
name: market-data-hub
description: >-
  Use when reading, staging, compacting, querying, or compiling historical and live market data from
  the shared local hub at /mnt/data/market-data/local/ across Kalshi, Polymarket US, Crypto.com US,
  sportsbook odds, US weather, CME futures, FX, options, or ThetaData while enforcing 3-way
  dev_train / private_exam / sealed_holdout firewall splits and the 255 GiB disk floor.
---

# Shared Local Market-Data Hub Consumer (`prediction-markets`)

Read-only consumer workflow for `/mnt/data/market-data/local/` (canonical multi-repo contract:
`/mnt/data/market-data/docs/LOCAL_HUB.md`). Never mutate Layer-1 raw archives, never delete Google Drive
data, never read `.env*` or credentials, and never expose `private_exam` or `sealed_holdout` slices inside
`dev_train` research sandboxes. `AGENTS.md` and `.agents/skills/research-harness/SKILL.md` apply without
restatement.

## 1. Bind `prediction-markets`'s 3-way split manifest

This repository's authoritative split-boundary manifest is `research/harness/configs/datasets.json`. Every
path read from Layer-1 raw archives (`local/<domain>/<provider>/`), Layer-2 compacted daily Parquets
(`local/clean/<domain>/<provider>/`), or Layer-3 staged batch workspaces (`local/batches/<batch_id>/`) MUST
pass `pm_harness.firewall.validate_path_for_stage(path, stage)` and run inside
`research/harness/scripts/sandbox.sh`.

## 2. Stage an isolated zero-copy batch workspace (`hub_stage.py`, host coordinator only)

Sandboxed workers have persistent write access only to their selected pack and `/tmp`; **the host
coordinator** runs `hub_stage.py build`, `list`, and `cleanup` outside the sandbox, while workers receive
and validate only their authorized stage paths.

Before launching a Stage-1 `dev_train` backtest wave or a lead-only `private_exam` run, materialize a
disposable zero-copy batch under `/mnt/data/market-data/local/batches/<batch_id>/` with `TZ=UTC`:

```bash
HUB_PY=/mnt/data/market-data/.venv/bin/python
HUB_ROOT=/mnt/data/market-data

# Build zero-copy hard-linked stage folders + UTC cutoff-filtered metadata + read-only DuckDB views
TZ=UTC "$HUB_PY" "$HUB_ROOT/scripts/hub_stage.py" build \
  --batch pm-<wave> \
  --manifest "$(git rev-parse --show-toplevel)/research/harness/configs/datasets.json" \
  --stage dev_train \
  [--datasets kalshi_eye,weather_free,pmdata_polymarket_us] \
  [--compile-pmticks KXBTC15M,KXETH15M,KXGOLD15M,KXSILVER15M,KXHIGHAUS]
```

What `hub_stage.py` creates inside `/mnt/data/market-data/local/batches/pm-<wave>/`:
- `dev_train/` — `0`-byte hard links to daily Parquets selected by filename date (`<= dev_train[1]`), plus
  UTC-filtered copies of unpartitioned metadata files (`markets.parquet`, `settlements.parquet`). Because
  `hub_stage.py` links partitioned files by filename date without inspecting row timestamps (and filters
  metadata by `close_time`/`settled_at`), the host coordinator MUST independently verify partition bounds
  (especially rejecting multi-date spanning files whose end date crosses the stage cutoff) and verify
  outcome-availability timestamps before handing a batch to workers.
- `dev_train.duckdb` — `< 1 MB` read-only DuckDB catalog exposing one SQL view per dataset.
- `pmticks_dev_train/*.pmticks` — optional packed 32-byte little-endian tick streams consumed by
  `research/engine/` (`pm-replay`). Treat `.pmticks` as a **limited book-replay input**: `hub_stage.py`
  rounds fractional sizes to whole contracts, merges files by series, and emits snapshot-level/delta frames
  only, while `pm-replay` maintains one book per stream, counts trade frames without matching resting
  orders, generates fills on signal frames (walking depth for takers and assuming full fill for passive
  makers), and omits unresolved markouts from horizon means (returning `0` only when none resolve). Require
  per-market separation, snapshot resets, preserved fractional quantities, modeled maker fills, and observed
  markout coverage before treating replay outputs as execution evidence.

## 3. Query read-only inside `sandbox.sh`

- Pass `--batch pm-<wave>` to `research/harness/scripts/sandbox.sh --mode=agent --stage=dev_train` (or read
  Layer-2 `local/clean/` paths validated through `pm_harness.firewall`).
- Always open staged DuckDB catalogs read-only and set DuckDB's temp directory inside `/tmp` (because the
  sandbox root is read-only while `/tmp` is writable):

```python
import duckdb
con = duckdb.connect("/mnt/data/market-data/local/batches/pm-<wave>/dev_train.duckdb", read_only=True)
con.execute("SET TimeZone = 'UTC'")
con.execute("SET temp_directory = '/tmp/duckdb_tmp'")
```

- **Performance & vendor physics rules (verified on `dev_train`):**
  - Filter on UTC `date` partitions first so single-day tests open one file instead of scanning a month.
  - On large `TIMESTAMPTZ` tables (`100M+` trade rows), use exact integer nanosecond truncation
    `epoch_ns(ts_recv) // 1000000000` (avoid `CAST(epoch(ts_recv) AS BIGINT)`, which rounds sub-second
    `23:59:59.900Z` timestamps UP across the UTC midnight cutoff!) instead of `extract('hour' ...)` to
    avoid per-row ICU timezone conversions.
  - **Kalshi (`kalshi_eye`):** Fractional contract sizes (`size` float); price exact fees via
    `pm_harness.venue_physics.kalshi_event_fee` (rounds upward to `$0.01` per order, so per-contract fee
    depends on order quantity); CF Benchmarks BRTI settles on closed `[T-60, T]`.
  - **Polymarket US (`pmdata_polymarket_us`):** `offer_prices` are YES asks; half-open `[T-60, T-1]` BRTI
    averaging; pre-`2026-11-11` Up/Down files had recording gaps; preserve exact
    `(market_slug, timestamp, local_timestamp)` replay order when reading or compacting L2.
  - **Weather (`weather_free`):** NOAA NBM `is_high = true` `valid_utc` is `00:00Z` of the NEXT UTC day —
    shift `-12h` to map to the local climate day (`MAE 1.74F` vs `4.34F` unshifted).
  - **Strictly sealed holdout datasets:** `tickfoundry-kalshi` (`2026-12-18..2026-12-24`) and Day-0
    `native-live` (`>= 2026-12-25`) are masked from `dev_train` and `private_exam` by `sandbox.sh` and
    excluded from staged batches.

## 4. Clean up disposable batches immediately after a wave (host coordinator only)

Remove batch workspaces on the host as soon as the wave finishes (Layer-1 raw archives and Layer-2
`local/clean/` stay untouched):

```bash
"$HUB_PY" "$HUB_ROOT/scripts/hub_stage.py" list
"$HUB_PY" "$HUB_ROOT/scripts/hub_stage.py" cleanup pm-<wave>
```

## 5. Compacting or registering new datasets (host operator only)

1. Land raw vendor downloads or live recorder flushes under `/mnt/data/market-data/local/<domain>/<provider>/`
   in UTC while enforcing `/mnt/data >= 255 GiB` free.
2. Promote into daily sorted ZSTD Parquets under `local/clean/` via `/mnt/data/market-data/scripts/hub_compact.py`
   (`hardlink` for already-daily files; `compact --sort-by ...` for small-file dumps or nightly live flushes).
3. Update `/mnt/data/market-data/local/CATALOG.md`, `/mnt/data/market-data/local/inventory.json`, and
   `research/harness/configs/datasets.json`.
