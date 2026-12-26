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
path read from Layer-3 staged batch workspaces (`local/batches/<batch_id>/<stage>/`), Layer-2 compacted
daily Parquets (`local/clean/<domain>/<provider>/`), or Layer-1 raw archives (`local/<domain>/<provider>/`)
MUST pass `pm_harness.firewall.validate_path_for_stage(path, stage)` (enforcing BOTH lower and upper date
bounds across all valid semantic dates, including Dukascopy 0-based BI5 months, rejecting invalid dates and
unregistered hub roots) and run inside `research/harness/scripts/sandbox.sh`.

## 2. Stage ONE authorized zero-copy batch workspace (`hub_stage.py`, host coordinator only)

Sandboxed workers have persistent write access ONLY to their selected pack and `/tmp`; **the host
coordinator** runs `hub_stage.py build`, `list`, and `cleanup` outside the sandbox (`--stage` is required):

```bash
HUB_ROOT=/mnt/data/market-data
HUB_PY="$HUB_ROOT/.venv/bin/python"
REPO_ROOT="$(git rev-parse --show-toplevel)"
BATCH="pm-wave-01"

TZ=UTC "$HUB_PY" -B "$HUB_ROOT/scripts/hub_stage.py" build \
  --batch "$BATCH" \
  --manifest "$REPO_ROOT/research/harness/configs/datasets.json" \
  --stage dev_train \
  --datasets kalshi_eye,weather_free,the_odds_api
```

Use a fresh batch ID and rebuild incomplete batches. Never retrofit a manifest or hand-link files.
The host checks the final `market-data-batch/v2` receipt in `MANIFEST.json` against the configured
root, stage paths, configuration hash and exact preflight bytes. Keep the receipt on the host.

What `hub_stage.py build` publishes atomically under `/mnt/data/market-data/local/batches/<batch>/`:
- `<stage>/` — `0`-byte POSIX hard links to Parquet and Dukascopy BI5 files whose semantic path dates all
  lie strictly inside `[stage_start, stage_end]`, plus UTC `[stage_start, stage_end]`-filtered copies of
  metadata Parquets (`markets`, `settlements`). Cross-device symlinks are refused.
- `<stage>/preflight_manifest.json` (`market-data-preflight/v1`) — stage-isolated coverage manifest built
  from Parquet footers (zero cross-stage information!) listing exact tables, file/row counts, observed date
  spans, series, sports, schema columns, `has_markets`, `has_fee_metadata`, `has_settlements`, exact
  day-level `book_trade_overlap_days`, `book_trade_series`, and `book_without_trade_series`.
- `<stage>.duckdb` — read-only DuckDB catalog exposing clean per-table views (`<dataset>__<table>`, e.g.,
  `kalshi_eye__book_l2`, `kalshi_eye__trades`, `kalshi_eye__markets`, `kalshi_eye__settlements`).
- *Note on `.pmticks`:* `--compile-pmticks` / `pm-replay` remain prototype helpers (whole-contract rounded
  sizes and merged series streams) and are not eligible for execution certification; use
  `pm_harness.replay.L2Book` and `FifoMakerOrder` for exact `Decimal` replay.

## 3. Preflight first, then query read-only inside positive-allowlist `sandbox.sh`

1. Pass `--batch <batch>` to `research/harness/scripts/sandbox.sh --mode=agent --stage=dev_train` —
   `sandbox.sh` mounts ONLY the authorized `<batch>/<stage>/`, `<stage>.duckdb`, and optional stage-specific
   `pmticks_<stage>` directory (when present) read-only via positive allowlist (zero access to Layer-1 raw,
   Layer-2 clean, host `MANIFEST.json`, or sibling stages; zero forbidden-path probing; never build custom
   per-pack sandbox launchers!).
2. Run zero-scan coverage preflight (`<100 ms`) BEFORE coding `strategy.py` or reserving trials:

```bash
PYTHONPATH=research/harness/src python3 -B -m pm_harness preflight \
  --batch-dir "$PM_MARKET_DATA_BATCH" \
  --stage dev_train \
  --dataset kalshi_eye \
  --tables book_l2,trades,markets,settlements \
  --series KXBTC15M \
  --require-maker-replay --require-markets --require-official-settlement
```

3. The host freezes [assignment evidence](../../../research/harness/README.md#assignment-evidence)
   before inspecting outcomes. For either screening stage pass `--batch-dir "$BATCH_DIR" --assignment "$ASSIGNMENT"`
   to `pm_harness reserve`. It runs the exact contract and weather checks in the development sandbox.
   Match assignment `venue` and `--venue` to the registered dataset with `kalshi` for `kalshi_eye`
   and `polymarket_us` for `pmdata_polymarket_us`.
   Use `BatchContext.connect_duckdb()` for read-only UTC catalog access. Before adopting
   `BatchContext.replay_events`, `l2_stream` or the weather helpers for screening, verify independent
   parity, source availability and time savings from staging through screening on representative
   cold and warm runs. Extract native Arrow nanoseconds with
   `batch[col].view(pa.int64())` after verifying the source units and UTC convention. Timezone-aware
   DuckDB timestamps can lose sub-microsecond precision even with `epoch_ns`. Apply both development
   bounds to receipts and all non-null venue clocks before initialization, counts, updates or tails.
4. **Verified vendor physics rules:**
   - **Kalshi (`kalshi_eye`):** `book_l2` and `trades` are independent tables (`book_l2` has 236 series vs
     fewer trade series); `markets` and `settlements` are date-partitioned (`markets/date=.../`); resolve
     fees strictly from contract metadata via `pm_harness.venue_physics.resolve_kalshi_event_fee`
     (`quadratic` vs `quadratic_with_maker_fees`, exact `fee_multiplier`, whole-cent ceiling per order,
     fractional `DOUBLE` sizes); CF Benchmarks BRTI settles on the 60 samples `[T-60, T-1]` (verified
     `3,666/3,666` in `r11`).
   - **Polymarket US (`pmdata_polymarket_us`):** `offer_prices` are YES asks; `[T-60, T-1]` BRTI averaging;
     pre-`2026-11-11` Up/Down files had recording gaps; replay each `market_slug` in `local_timestamp` receipt order
     and reject stale venue snapshots; `markets.parquet` lacks official strikes/settlement winners (never promote terminal quotes!).
   - **The Odds API (`the_odds_api`):** Clean tree preserves `<sport>__<tier>__<date>.parquet` (zero
     multi-sport collisions).
   - **Dukascopy BI5 (`dukascopy_s3`):** Zero-based months (`00`..`11`); FX pairs (`EURUSD`, `GBPUSD`,
     `USDJPY`, `USDCAD`) start `2025-05-20`, while metals/energy/indices span `2012–2025`.
   - **Weather (`weather_free`):** NOAA NBM `is_high = true` `valid_utc` (`fhr=24`, `00:00Z`) maps to the
     previous climate day. Keep `noaa_hrrr_3km` separate from `noaa_hrrr_3km_f00_f18`. Use the
     named `weather_free__<table>` views for HRRR, NBM v5, MOS, ASOS and CLI. Parse monthly ASOS
     `obs_utc` as UTC minutes. Both `iem_asos_1m` and `iem_cli` require the station's verified fixed
     `standard_utc_offset_minutes`. Missing individual publication or receipt evidence blocks executable use.
   - **Strictly sealed holdout datasets:** `tickfoundry-kalshi` (`2026-12-18..2026-12-24`) and Day-0
     `native-live` (`>= 2026-12-25`) are excluded from `dev_train` and `private_exam` batches.

## 4. Clean up disposable batches after a wave (host coordinator only)

```bash
"$HUB_PY" -B "$HUB_ROOT/scripts/hub_stage.py" list
"$HUB_PY" -B "$HUB_ROOT/scripts/hub_stage.py" cleanup "$BATCH"
```

## 5. Compacting or registering new datasets (host operator only)

1. Land raw vendor downloads or live recorder flushes under `/mnt/data/market-data/local/<domain>/<provider>/`
   in UTC while enforcing `/mnt/data >= 255 GiB` free (exit `42` below floor).
2. Promote into `local/clean/` via `/mnt/data/market-data/scripts/hub_compact.py` (`hardlink` preserves full
   non-date parent path identity with collision refusal; `compact --sort-by ...` compacts one table schema
   per destination directory).
3. Update `/mnt/data/market-data/local/CATALOG.md`, `inventory.json`, and `research/harness/configs/datasets.json`.
