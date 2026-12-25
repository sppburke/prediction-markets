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
- **Kernel-enforced sandbox (`research/harness/scripts/sandbox.sh`):** Run every offline research job,
  test and sweep inside `sandbox.sh` with cgroup CPU/RAM/swap caps, network isolation (`--unshare-net`),
  and positive allowlist mounts:

```bash
research/harness/scripts/sandbox.sh --mode=<quick|build|sweep|agent> \
  --stage=<dev_train|private_exam|holdout> [--pack <pack>] -- <command>
```

| Mode | Wall cap | Enforcement & limits | Use for |
|---|---:|---|---|
| `quick` | `30s` | `systemd-run --user --scope`: `CPUQuota=400%`, `MemoryHigh=6G`, `MemoryMax=8G`, `MemorySwapMax=0`, `nice 19`, `ionice 3`, `bwrap`, `--unshare-net`, `--unshare-pid` | Hash/ledger verification, firewall tests, fee/capacity checks |
| `build` | `300s` | Same per-invocation caps | Harness unit suite, causality checks, pack validation |
| `agent` | `2h` | Positive allowlist: conceals `$HOME` credentials, `.env*`, `private_exam` / `sealed_holdout` slices and live telemetry; RO-binds `dev_train` data + read-only academic paper DB + `execution_physics.v1` ONLY; writable pack dir only | Stage-1 `strategy-research` alpha discovery |
| `sweep` | `12h` | Single-slot `flock` admission queue + `/mnt/data` free disk floor (`>= 255 GiB`, exit `42`) + `MemAvailable >= 8 GiB` (exit `46`) + `--unshare-net` | Heavy replay sweeps, bootstrap runs, lead-only private exams |

- **Exit codes:** `2` = invalid arguments/config; `42` = `/mnt/data` free disk `< 255 GiB`; `46` = host
  `MemAvailable < 8 GiB`; `143` = wall-time cap reached. Never bypass `42` or `46`. Clean all temporary
  scratch files via `trap` on exit.

## 2. Three-way physical data firewall (`research/harness/configs/datasets.json`)

Every acquired local dataset under `/mnt/data/market-data/local/` is assigned explicit, fail-closed date
boundaries enforced by `pm_harness.firewall.validate_path_for_stage(path, stage)` and `sandbox.sh`:

| Dataset family (canonical local hub) | `dev_train` (Stage-1 visible) | `private_exam` (Lead-only) | `sealed_holdout` (Single-use veto) |
|---|---|---|---|
| **Kalshi Eye** (`prediction-markets/kalshi-eye`: `book_l2`, `trades`, `bbo_1m`, `markets`, `settlements`, `cf_index`, `chainlink`, `spot`, `coinbase_*`, `kraken_*`) | `2026-10-12 .. 2026-11-30` (clean core `>= 2026-11-11`) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` (+ virgin native live L2 `>= 2026-12-25`) |
| **PMData Polymarket US** (`prediction-markets/pmdata-polymarket-us`: `l2`, `trades`, `markets.parquet`) | `2026-11-11 .. 2026-11-30` (pre-Nov-11 incomplete) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` (+ virgin native live L2 `>= 2026-12-25`) |
| **PMData Direct Chainlink** (`crypto/pmdata-chainlink`: `streams`, `streams_twap30s`, `streams_twap60s`) | `2026-06-07 .. 2026-11-30` | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **TickFoundry Kalshi** (`prediction-markets/tickfoundry-kalshi`: `kalshi_l1`, `kalshi_trades`, `kalshi_ticker`) | **Hidden** (cross-vendor holdout check only) | **Hidden** | `2026-12-18 .. 2026-12-24` (independent clock/fill verification vs Kalshi Eye) |
| **The Odds API** (`sports/the-odds-api`: 10-book synchronized Pinnacle/Circa/Betfair/DK/FD/Kalshi/PM US/Novig/ProphetX) | `<= 2026-11-30` (multi-season `2025-08..2026-11-30`) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **Multi-year external anchors** (`futures/cme-1s`, `futures/databento`, `fx/dukascopy-s3`, `options/0dte-captured`, `thetadata-gdrive`, `crypto/binance-1m`, `macro/`) | `<= 2025-12-31` (or `<= 2026-07-31` for pre-Oct-2026 priors, matching sibling repo firewalls) | `2026-01-01 .. 2026-07-31` (where unsealed) | `>= 2026-08-01` (strictly sealed) |
| **Free Weather Archives** (NOAA NBM/HRRR/GEFS, ECMWF Open Data, IEM NWS CLI + 1m ASOS) | `<= 2026-11-30` (multi-year station calibration) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |

- **Never widen mounts:** Stage-1 workers see ONLY `dev_train`, `~/git/academic-papers/rag/academic.db`
  (immutable read-only via `research/harness/scripts/query_papers_ro.py`), and sanitized outcome-blind
  `execution_physics.v1`.
- **Never use Kalshi Demo (`demo.kalshi.co`) for market data or shadow calibration:** Demo is a separate
  sparse exchange; use production market-data feeds for recording and replay, and demo strictly for wire/auth
  integration tests.

## 3. Authoritative harness modules (`research/harness/src/pm_harness/`)

| Module | Owns | Non-negotiable invariant |
|---|---|---|
| `venue_physics.py` + `configs/venue_physics.json` | Exact `Decimal` fee schedules (Kalshi parabolic taker `ceil(0.07·C·p·(1-p))`, maker/combo tiers, Kalshi Perps `0.72/0.12` & `1.68/0.28 bp`, PM US post-Dec-31 standard zero-promo fees, Crypto.com US VIP 0–2), settlement averaging intervals (`Kalshi [T-60, T]`, `PM US [T-60, T-1]`), Dutch-book/ladder arb net edge, Equivalence Certificate validation, square-root impact capacity (`1/9` marginal-Sharpe cliff, `4/9` peak profit), markout toxicity ceilings (`100ms <= 0.25¢`, `1s <= 0.35¢`, `5s <= 0.45¢`) and resetting Page-CUSUM | Zero floating-point money/fee math; never price PM US with the expired 2026 70% API taker promo |
| `firewall.py` + `configs/datasets.json` | Fail-closed stage/path enforcement (`validate_path_for_stage`) and closed-key `execution_physics.v1` schema validator | Rejects any path crossing into `private_exam`, `sealed_holdout`, `.env*`, or live PnL/win-rate/equity fields |
| `evidence.py` | Content-addressed immutable `EvidenceEnvelope` (`pm-research-evidence/v1`, canonical JSON, length-prefixed SHA-256, `ArtifactRef` symlink/escape rejection, atomic `0444`) and file-locked hash-chained `TrialLedger` | Never overwrite completed envelopes; verify chain integrity and `0` open/uncompleted trials |
| `stats.py` | Brier score, log-loss, ECE, deterministic circular-block bootstrap (`B >= max(1000, ceil(10·s·(s+1)))`), step-up Benjamini-Hochberg (`q <= 0.05`), Romano-Wolf `maxT` (`alpha_s = 0.10 / (s·(s+1))`), per-book independence (`max(|rho_daily|, |rho_trade|) <= 0.35`), spectral `N_eff`, Quarter-Kelly & simplex collateral cap | Reject non-finite inputs; enforce individual per-book correlation separately (never pooled) |
| `registration.py` | `REGISTRATION.sha256` generator/verifier (rejects symlinks, escapes, post-lock edits), fail-closed pre-code Explain-the-Mechanism-First gate (`validate_mechanism_first`: 4 required sections, `<= 2` free parameters, `<= 6` arms, zero OOS/holdout date or verdict leaks), causality verifier (`verify_causality_suite`), latency-delay & `±15%` plateau checks | Any edit after hashing or missing/leaking mechanism justification invalidates reservation and exam submission |
| `ledger.py` + `configs/aum_tiers.json` + `research/memory/RESEARCH_PRIORS.md` | Host-owned campaign ledger, shared design-slice priors/memory (`ALPHA_ANATOMY.md`, `RESEARCH_PRIORS.md`), frontier allocator (shared `flock`, hash-chained reservations, `<= 2` parameter cap, mechanism deduplication, closed dead-ends registry, stagnation tracking, AUM Tier 0–5 rules, `FRONTIER_BRIEF.md` renderer pinned with `## How Our Live Alpha Works`, and leak-checked `append_design_lesson`) | Never reset family trial counts; keep private exam & holdout ledgers and results physically separated from Stage-1 memory and workers |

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
