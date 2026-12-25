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

## 2. Stage an isolated zero-copy batch workspace (`hub_stage.py`)

Before launching a Stage-1 `dev_train` backtest wave or a lead-only `private_exam` run, materialize a
disposable zero-copy batch under `/mnt/data/market-data/local/batches/<batch_id>/`:

```bash
HUB_PY=/mnt/data/market-data/.venv/bin/python
HUB_ROOT=/mnt/data/market-data

# Build zero-copy hard-linked stage folders + cutoff-filtered metadata + read-only DuckDB views
"$HUB_PY" "$HUB_ROOT/scripts/hub_stage.py" build \
  --batch pm-<wave> \
  --manifest /home/sean/git/prediction-markets/research/harness/configs/datasets.json \
  --stage dev_train \
  [--datasets kalshi_eye,weather_free,pmdata_polymarket_us] \
  [--compile-pmticks KXBTC15M,KXETH15M,KXGOLD15M,KXHIGHAUS]
```

What `hub_stage.py` creates inside `/mnt/data/market-data/local/batches/pm-<wave>/`:
- `dev_train/` — `0`-byte hard links strictly to `date <= dev_train[1]` daily Parquets, plus tiny
  cutoff-filtered copies of unpartitioned metadata files (`markets.parquet`, `settlements.parquet`) so zero
  future rows exist anywhere in the workspace.
- `dev_train.duckdb` — `< 1 MB` read-only DuckDB catalog exposing one SQL view per dataset.
- `pmticks_dev_train/*.pmticks` — optional packed 32-byte little-endian tick streams consumed directly by
  the compiled Rust L2 replay engine in `research/engine/` (`60M+ frames/sec`, `< 50 MB` RAM).

## 3. Query read-only inside `sandbox.sh`

- Pass `--batch pm-<wave>` to `research/harness/scripts/sandbox.sh --mode=agent --stage=dev_train` (or read
  Layer-2 `local/clean/` paths validated through `pm_harness.firewall`).
- Always open staged DuckDB catalogs read-only and set DuckDB's temp directory inside `/tmp` (because the
  sandbox root is read-only while `/tmp` is writable):

```python
import duckdb
con = duckdb.connect("/mnt/data/market-data/local/batches/pm-<wave>/dev_train.duckdb", read_only=True)
con.execute("SET temp_directory = '/tmp/duckdb_tmp'")
```

- **Performance & vendor physics rules (verified on `dev_train`):**
  - Filter on UTC `date` partitions first so single-day tests open one file instead of scanning a month.
  - On large `TIMESTAMPTZ` tables (`100M+` trade rows), use integer `CAST(epoch(ts_recv) AS BIGINT)`
    arithmetic instead of `extract('hour' ...)` to avoid per-row ICU timezone conversions (`50x` faster).
  - **Kalshi (`kalshi_eye`):** Fractional contract sizes (`size` float); exact parabolic taker fee
    `ceil(0.07 * C * p * (1 - p))`; CF Benchmarks BRTI settles on closed `[T-60, T]`.
  - **Polymarket US (`pmdata_polymarket_us`):** `offer_prices` are YES asks; half-open `[T-60, T-1]` BRTI
    averaging; pre-`2026-11-11` Up/Down files had recording gaps; preserve exact
    `(market_slug, timestamp, local_timestamp)` replay order when reading or compacting L2.
  - **Weather (`weather_free`):** NOAA NBM `is_high = true` `valid_utc` is `00:00Z` of the NEXT UTC day —
    shift `-12h` to map to the local climate day (`MAE 1.74F` vs `4.34F` unshifted).
  - **Strictly sealed holdout datasets:** `tickfoundry-kalshi` (`2026-12-18..2026-12-24`) and Day-0
    `native-live` (`>= 2026-12-25`) are kernel-masked from `dev_train` and `private_exam`.

## 4. Clean up disposable batches immediately after a wave

Remove batch workspaces as soon as the wave finishes (Layer-1 raw archives and Layer-2 `local/clean/` stay
untouched):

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
