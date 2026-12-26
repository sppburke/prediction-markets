---
name: research-harness
description: >-
  Use when operating or extending research/harness/ for offline Kalshi, Polymarket US, and Crypto.com US
  strategy prototyping, sandboxed data access, venue fee and settlement modeling, causality testing,
  statistical evaluation, immutable evidence envelopes, and trial-ledger management. Grants zero live
  trading, exchange-order, or production deployment authority.
---

# Research harness operations

Authoritative method references: [research/harness/PLAYBOOK.md](../../../research/harness/PLAYBOOK.md),
[research/harness/README.md](../../../research/harness/README.md), and
[.agents/skills/market-data-hub/SKILL.md](../market-data-hub/SKILL.md) (for staging, compacting, and
querying `/mnt/data/market-data/local/` across Layer-1 raw, Layer-2 `local/clean/`, and Layer-3
`local/batches/` workspaces). Read before running any market-data study. `AGENTS.md` applies without
restatement.

## 1. Authority, isolation and resource caps

- **Zero live authority:** Never submit exchange orders, read production credentials (`.env`, `.env.vendors`,
  SSH keys, Supabase secrets), or touch production hosts from inside research runs. Research ends in a
  cryptographically locked strategy pack (`REGISTRATION.md` + `REGISTRATION.sha256`) or a written
  graduation handoff.
- **Layer boundary:** Production crates (`platform/`, `venues/`, `strategies/`) must never depend on
  `research/` (`scripts/check_layer_boundaries.py`). Large raw datasets stay outside git in
  `/mnt/data/market-data/local/` and git-ignored `data/`.
- **Isolated sandbox (`research/harness/scripts/sandbox.sh`):** Run every market-data research job and
  sweep inside `sandbox.sh` with both `systemd-run --user` and `bwrap` installed (the `bwrap`-only fallback
  runs without cgroup or wall-time enforcement). Note the exact isolation boundary: `sandbox.sh` mounts the
  host filesystem read-only, overlays tmpfs masks on selected credential directories/files and configured
  date patterns (leaving the rest of the host filesystem and unmasked raw dataset paths readable), isolates
  network and PID namespaces (`--unshare-net --unshare-pid`), exports `--batch` via `PM_MARKET_DATA_BATCH`,
  and grants writable access only to the selected pack (`--pack`) and `/tmp`. Because `sandbox.sh` is a
  mask-based read-only wrapper rather than a positive-allowlist filesystem, and because `firewall.py` checks
  registered `datasets.json` roots using full `YYYY-MM-DD` date tokens (so unregistered paths and monthly
  `YYYY-MM` raw partitions such as `iem_asos_1m/2026-12/` evade `firewall.py` date checks, and holdout
  authorization stays host-side), always stage and independently verify daily stage-only batch directories
  (`hub_stage.py` with `TZ=UTC`) before launching workers:

```bash
research/harness/scripts/sandbox.sh --mode=<quick|build|sweep|agent> \
  --stage=<dev_train|private_exam|holdout> [--pack <pack>] [--batch <batch_id>] -- <command>
```

| Mode | Wall cap | Enforcement & limits | Use for |
|---|---:|---|---|
| `quick` | `30s` | Requires `systemd-run --user --scope` + `bwrap`: `CPUQuota=400%`, `MemoryHigh=6G`, `MemoryMax=8G`, `MemorySwapMax=0`, `nice 19`, `ionice 3`, `--unshare-net`, `--unshare-pid` | Hash/ledger verification, firewall tests, fee/capacity checks |
| `build` | `300s` | Same per-invocation caps | Harness unit suite, causality checks, pack validation |
| `agent` | `2h` | Read-only host root with tmpfs masks concealing selected credential paths (such as `~/.ssh`, `~/.aws`, `~/.config/prediction-markets`, repo `.env` / `.env.local` / `.env.vendors`) and configured `private_exam` / `sealed_holdout` date patterns; read-only academic paper DB + `execution_physics.v1`; persistent writes restricted to `--pack` and `/tmp` | Stage-1 `strategy-research` alpha discovery on verified `dev_train` batches |
| `sweep` | `12h` | Single-slot `flock` admission queue + disk floor (`PM_HARNESS_MIN_DISK_GIB`, exit `42`) + memory floor (`PM_HARNESS_MIN_MEM_GIB`, exit `46`) + `--unshare-net` | Heavy replay sweeps, bootstrap runs, lead-only private exams |

- **Exit codes & cleanup:** `2` = invalid arguments/config; `42` = `/mnt/data` free disk below
  `PM_HARNESS_MIN_DISK_GIB`; `46` = host `MemAvailable` below `PM_HARNESS_MIN_MEM_GIB` (never bypass `42`
  or `46`). `systemd-run` wall-time termination exits non-zero (exact signal code depends on the wrapped
  process). `sandbox.sh` removes its own temporary directory on exit; the supervising host process remains
  responsible for verifying worker scratch cleanup.

## 2. Three-way data firewall (`research/harness/configs/datasets.json`)

Every registered dataset under `/mnt/data/market-data/local/` has explicit date boundaries in
`research/harness/configs/datasets.json`, checked by `pm_harness.firewall.validate_path_for_stage(path, stage)`
and masked per stage by `sandbox.sh`. Unregistered datasets (e.g., `futures/databento`, `thetadata-gdrive`)
must be added to `datasets.json` before use:

| Dataset family (registered in `datasets.json`) | `dev_train` (Stage-1 visible) | `private_exam` (Lead-only) | `sealed_holdout` (Single-use veto) |
|---|---|---|---|
| **Kalshi Eye** (`prediction-markets/kalshi-eye`: `book_l2`, `trades`, `bbo_1m`, `markets`, `settlements`, `cf_index`, `chainlink`, `spot`, `coinbase_*`, `kraken_*`) | `2026-10-12 .. 2026-11-30` (clean core `>= 2026-11-11`) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` (+ virgin native live L2 `>= 2026-12-25`) |
| **PMData Polymarket US** (`prediction-markets/pmdata-polymarket-us`: `l2`, `trades`, `markets.parquet`) | `2026-11-11 .. 2026-11-30` (pre-Nov-11 incomplete) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` (+ virgin native live L2 `>= 2026-12-25`) |
| **PMData Direct Chainlink** (`crypto/pmdata-chainlink`: `streams`, `streams_twap30s`, `streams_twap60s`) | `2026-06-07 .. 2026-11-30` | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **TickFoundry Kalshi** (`prediction-markets/tickfoundry-kalshi`: `kalshi_l1`, `kalshi_trades`, `kalshi_ticker`) | **Hidden** (cross-vendor holdout check only) | **Hidden** | `2026-12-18 .. 2026-12-24` (independent clock/fill verification vs Kalshi Eye) |
| **The Odds API** (`sports/the-odds-api`: 10-book synchronized Pinnacle/Circa/Betfair/DK/FD/Kalshi/PM US/Novig/ProphetX) | `<= 2026-11-30` (`2025-08 .. 2026-11-30`) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **Multi-year external anchors** (`futures/cme-1s`, `fx/dukascopy-s3`, `options/0dte-captured`, `crypto/binance-1m`) | `<= 2025-12-31` | `2026-01-01 .. 2026-07-31` | `>= 2026-08-01` (strictly sealed) |
| **Macro archives** (`macro/`) | `<= 2026-11-30` | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **Free Weather Archives** (`weather/`: implemented collectors `NOAA NBM`, `IEM NWS CLI`, `IEM 1m ASOS`, live `NWS`; external `HRRR`/`GEFS`/`ECMWF` only if separately acquired and staged) | `<= 2026-11-30` (verify publication/receipt timestamps before causal replay) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **Native Live Recorders** (`prediction-markets/native-live`) | **Hidden** | **Hidden** | `>= 2026-12-25` (virgin live L2) |

- **Never widen mounts:** Stage-1 workers read ONLY verified `dev_train` stage workspaces,
  `~/git/academic-papers/rag/academic.db` (immutable read-only via
  `research/harness/scripts/query_papers_ro.py`), and sanitized outcome-blind `execution_physics.v1`.
- **Never use Kalshi Demo (`demo.kalshi.co`) for market data or shadow calibration:** Demo is a separate
  sparse exchange; use production market-data feeds for recording and replay, and demo strictly for wire/auth
  integration tests.

## 3. Authoritative harness modules (`research/harness/src/pm_harness/`)

| Module | Owns | Non-negotiable invariant & caller scope |
|---|---|---|
| `venue_physics.py` + `configs/venue_physics.json` | Exact `Decimal` fee schedules with order-size rounding (Kalshi parabolic taker `ceil` to `$0.01`/order, maker/combo tiers, Kalshi Perps `0.72/0.12` & `1.68/0.28 bp`, PM US post-Dec-31 standard zero-promo fees rounded to `$0.0001`/order, Crypto.com US VIP 0–2), settlement averaging intervals (`Kalshi [T-60, T]`, `PM US [T-60, T-1]`), exhaustive Dutch-book basket edge (callers check strike-ladder monotonicity separately), structural Equivalence Certificate check (callers verify signatures/expiry/oracle rules separately), float-based square-root impact capacity (`1/9` marginal-Sharpe cliff, `4/9` peak profit), markout toxicity ceilings (`100ms <= 0.25¢`, `1s <= 0.35¢`, `5s <= 0.45¢`) and float-based resetting Page-CUSUM detector | Zero floating-point money/fee math; always price per-order rounding at actual order quantity (never use expired 2026 PM US 70% API taker promo) |
| `firewall.py` + `configs/datasets.json` | Registered-root stage/path checks (`validate_path_for_stage`) and closed-key `execution_physics.v1` schema validator (`sample_signals` in multiples of `30`; unknown keys rejected) | Rejects `.env*`, credentials, registered paths crossing stage bounds, and live PnL/win-rate/equity keys; host must independently verify stage-only batch contents and holdout authorization |
| `evidence.py` | Content-addressed immutable `EvidenceEnvelope` (`pm-research-evidence/v1`, canonical JSON, length-prefixed SHA-256, `ArtifactRef` symlink/escape rejection, atomic `0444`) and file-locked hash-chained `TrialLedger` (`open_trial_ids()` tracks both `PRE_REGISTERED` and `EXAM_START`) | Never overwrite completed envelopes; verify chain integrity and `0` open/uncompleted trials |
| `stats.py` | Brier score, log-loss, ECE, deterministic circular-block bootstrap (`B >= max(1000, ceil(10·s·(s+1)))`, requires `1 <= block_len <= n`), step-up Benjamini-Hochberg (`q <= 0.05`), Romano-Wolf `maxT` (`alpha_s = 0.10 / (s·(s+1))`), single-series per-incumbent correlation helper, spectral `N_eff`, single-position Quarter-Kelly helper | Reject non-finite inputs; callers evaluate daily and trade correlations separately (verifying non-constant series) and enforce aggregate binary simplex collateral (`sum w_i <= 1`) |
| `registration.py` | `REGISTRATION.sha256` generator/verifier (rejects symlinks, escapes, post-lock edits), fail-closed pre-code Explain-the-Mechanism-First check (`validate_mechanism_first`: 4 required headings, `<= 2` free parameters across static `PARAM_GRID` when present, `<= 6` arms, known OOS/holdout pattern check), causality perturbation verifier (`verify_causality_suite`), and `±15%` plateau helper | Any edit after hashing invalidates the lock; callers run delayed replay and peeking negative controls separately, and the host reconciles frozen rules, Stage-1 evidence, trial records and digest before exam admission |
| `ledger.py` + `configs/aum_tiers.json` + `research/memory/RESEARCH_PRIORS.md` | Host-owned campaign ledger, shared design-slice priors/memory (`ALPHA_ANATOMY.md`, `RESEARCH_PRIORS.md`), frontier allocator (shared `flock`, hash-chained reservations, active-tier `authorized_families` enforcement, `<= 2` parameter cap, exact-cell deduplication, closed dead-ends registry, stagnation tracking, AUM Tier 0–5 rules, `FRONTIER_BRIEF.md` renderer pinned with `## How Our Live Alpha Works`, and leak-checked `append_design_lesson`) | Never reset family trial counts; keep private exam & holdout ledgers and results physically separated from Stage-1 memory and workers |

## 4. Standard verification commands

```bash
# Pure-Python deterministic harness unit suite (runs in <1s, zero external data required)
PYTHONPATH=research/harness/src python3 -B -m unittest discover -s research/harness/tests

# Sandbox shell syntax and read-only literature query check
bash -n research/harness/scripts/sandbox.sh
python3 -B research/harness/scripts/query_papers_ro.py stats

# Verify pre-code Mechanism-First gate, strategy pack lock, and trial ledger integrity
PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>
PYTHONPATH=research/harness/src python3 -B -m pm_harness verify-pack research/packs/<pack>
PYTHONPATH=research/harness/src python3 -B -m pm_harness verify-ledger <path/to/trials.jsonl>
```
