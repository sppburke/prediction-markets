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
[.agents/skills/market-data-hub/SKILL.md](../market-data-hub/SKILL.md). Read before running any
market-data study. `AGENTS.md` applies without restatement.

## 1. Authority, positive-allowlist isolation and resource caps

- **Zero live authority:** Never submit exchange orders, read production credentials (`.env`, `.env.vendors`,
  SSH keys, Supabase secrets), or touch production hosts from inside research runs. Research ends in a
  cryptographically locked strategy pack (`REGISTRATION.md` + `REGISTRATION.sha256`) or a written
  graduation handoff.
- **Layer boundary:** Production crates (`platform/`, `venues/`, `strategies/`) must never depend on
  `research/` (`scripts/check_layer_boundaries.py`). Large raw datasets stay outside git in
  `/mnt/data/market-data/local/` and git-ignored `data/`.
- **Positive-allowlist sandbox (`research/harness/scripts/sandbox.sh`):** Run every market-data research job
  and sweep inside `sandbox.sh` with `--batch <batch_id>`. `sandbox.sh` uses strict positive allowlist
  mounts (never `--ro-bind / /` and never probing forbidden directories!), `--clearenv` with an explicit
  runtime environment, `--unshare-net --unshare-pid`, read-only OS/venv/repo/papers plus ONLY the authorized
  `<batch>/<stage>/` + `<stage>.duckdb` + optional frozen `execution_physics.v1` JSON (`--telemetry`), and
  persistent write access ONLY to `--pack` and a private `/tmp` directory cleaned on exit. `--mode=agent`
  is restricted strictly to `--stage=dev_train`, and `MIN_DISK_GIB` can never be lowered below `255 GiB`.

```bash
research/harness/scripts/sandbox.sh --mode=<quick|build|sweep|agent> \
  --stage=<dev_train|private_exam|holdout> [--pack <pack>] [--batch <batch_id>] \
  [--telemetry <profile.json>] -- <command>
```

| Mode | Wall cap | Enforcement & limits | Use for |
|---|---:|---|---|
| `quick` | `30s` | `systemd-run --user --scope` (`CPUQuota=400%`, `MemoryHigh=6G`, `MemoryMax=8G`, `MemorySwapMax=0`, `nice 19`, `ionice 3`) or `timeout` fallback + positive-allowlist `bwrap` (`--clearenv`, `--unshare-net`, `--unshare-pid`) | Hash/ledger verification, preflight, firewall tests, fee/capacity checks |
| `build` | `300s` | Same per-invocation caps | Harness unit suite, causality checks, pack validation |
| `agent` | `2h` | Restricted strictly to `--stage=dev_train`; zero access to raw hub, clean hub, sibling batches/stages, credentials, or operational telemetry; writes restricted to `--pack` and `/tmp` | Stage-1 `strategy-research` alpha discovery |
| `sweep` | `12h` | Single-slot `flock` admission queue + disk floor (`>= 255 GiB`, exit `42`) + memory floor (`PM_HARNESS_MIN_MEM_GIB`, exit `46`) | Heavy replay sweeps, bootstrap runs, lead-only private exams |

- **Exit codes & cleanup:** `2` = invalid arguments/stage/config; `42` = `/mnt/data` free disk `< 255 GiB`;
  `46` = host `MemAvailable` below `PM_HARNESS_MIN_MEM_GIB` (never bypass `42` or `46`).

## 2. Three-way data firewall (`research/harness/configs/datasets.json`)

Every registered dataset under `/mnt/data/market-data/local/` has explicit date boundaries in
`research/harness/configs/datasets.json`, enforced fail-closed by `hub_stage.py`, positive-allowlist
`sandbox.sh`, and `pm_harness.firewall.validate_path_for_stage(path, stage)` (two-sided lower+upper bounds,
BI5 0-based months, invalid-date rejection, unregistered-hub-path rejection, concealed host `MANIFEST.json`,
and stage-local `preflight_manifest.json`):

| Dataset family (registered in `datasets.json`) | `dev_train` (Stage-1 visible) | `private_exam` (Lead-only) | `sealed_holdout` (Single-use veto) |
|---|---|---|---|
| **Kalshi Eye** (`prediction-markets/kalshi-eye`) | `2026-10-12 .. 2026-11-30` (clean core `>= 2026-11-11`) | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` (+ native live `>= 2026-12-25`) |
| **PMData Polymarket US** (`prediction-markets/pmdata-polymarket-us`) | `2026-11-11 .. 2026-11-30` | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` (+ native live `>= 2026-12-25`) |
| **PMData Direct Chainlink** (`crypto/pmdata-chainlink`) | `2026-06-07 .. 2026-11-30` | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **TickFoundry Kalshi** (`prediction-markets/tickfoundry-kalshi`) | **Hidden** | **Hidden** | `2026-12-18 .. 2026-12-24` |
| **The Odds API** (`sports/the-odds-api`, 10 books) | `2025-08-15 .. 2026-11-30` | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **Multi-year external anchors** (`cme_1s`, `dukascopy_s3`, `thetadata_options`, `binance_1m`) | `<= 2025-12-31` | `2026-01-01 .. 2026-07-31` | `>= 2026-08-01` |
| **Macro archives & Free Weather** (`macro_calendar`, `weather_free`) | `<= 2026-11-30` | `2026-12-01 .. 2026-12-17` | `>= 2026-12-18` |
| **Native Live Recorders** (`prediction-markets/native-live`) | **Hidden** | **Hidden** | `>= 2026-12-25` |

## 3. Authoritative harness modules (`research/harness/src/pm_harness/`)

| Module | Owns | Non-negotiable invariant |
|---|---|---|
| `firewall.py` + `configs/datasets.json` | Fail-closed path validation (`validate_path_for_stage`, lower+upper bounds, BI5 0-based months, unregistered hub rejection) and closed-7-key mechanical `execution_physics.v1` validator | Rejects `.env*`, credentials, cross-stage paths, invalid dates, aggregate host `MANIFEST.json`, and any outcome/timestamp/count/free-text key in telemetry |
| `preflight.py` | Fast manifest-only `check_preflight`, assignment-bound `check_assignment` and read-only `BatchContext` projections | The host verifies the publication receipt, then the sandbox checks the exact stage manifest digest, authorized paths, contract-day overlap, terms, fees, settlements and requested weather evidence |
| `l2_stream.py` and `weather.py` | Receipt-ordered execution using the shared replay primitives and causal source alignment | Preserve native Arrow nanoseconds, both development bounds, invalid book states and every eligible fill in coverage. Require verified per-revision availability and the frozen forecast schedule |
| `telemetry_physics.py` | Outcome-blind aggregate builder, temporal eligibility filter (`max(ts_event, ts_recv, ts_avail, ts_horizon_end) <= cutoff_ns`), fixed `30`-event cadence publisher, private receipt, and independent SHA-256 verifier (`publish-telemetry` / `verify-telemetry`) | Single execution mode only; per-metric `>= 30` support; partial batches leave bytes unchanged; raw telemetry, receipts, and release history stay lead-only |
| `venue_physics.py` + `configs/venue_physics.json` | Exact `Decimal` fee schedules (`resolve_kalshi_event_fee` failing closed on missing `fee_type`/`fee_multiplier`, fractional sizes), verified 60-sample `[T-60, T-1]` BRTI averaging (`require_complete=True`), `MATCH`/`MISMATCH`/`UNKNOWN` Equivalence Certificates, `sqrt_impact_capacity`, markout ceilings with coverage check, Page-CUSUM | Zero floating-point money/fee math; never guess missing fee metadata or assume expired 2026 promos |
| `replay.py` | Shared exact-`Decimal` `L2Book` (Kalshi Eye two-type empty-snapshot semantics + negative-depth invalidation + `walk_taker`) and `FifoMakerOrder` (queue sensitivity + cancel-race tagging) | Eliminates per-pack replay duplication and preserves exact `Decimal` fills |
| `portfolio.py` | Account-level exact-`Decimal` cash, tier event-debit cap, isolated-perp maintenance-margin survival (`replay_capital`), `capital_velocity`, and matched-day `incremental_log_growth` ($\Delta g$) | Halts immediately as infeasible on first negative cash, maintenance-margin breach, or tier budget exceedance |
| `stats.py` | Brier, log-loss, ECE, non-degenerate circular-block bootstrap (`validate_block_length` rejects `block_len > n // 2`; `adaptive_block_lengths`), BH, Romano-Wolf `maxT`, exact single-pass `circular_block_joint_inference` (with per-arm marginal collapse checks and `study_index_s` replicate/alpha-spending enforcement), `event_effective_sample_size`, `required_effective_sample_size`, `shrink_edge_empirical_bayes`, fail-closed zero-variance `check_per_book_independence`, spectral `N_eff`, Quarter-Kelly | Prevents finite-sample bootstrap degeneracy, per-arm marginal collapse, and under-powered replicate counts |
| `registration.py` & `evidence.py` | `REGISTRATION.sha256` locking/verification, pre-code Explain-the-Mechanism-First gate (`<= 2` free params, `<= 6` arms, zero OOS leaks), causality perturbation suite, `±15%` plateau, `compare_golden_traces` (`compare-traces`), `EvidenceEnvelope`, `TrialLedger` | Any post-lock edit invalidates checksum; golden traces compare decisions, refusals, fills, fees, and cash identically |
| `ledger.py` + `configs/aum_tiers.json` | Single chronological dev-only reducer rejecting `EXAM_*` events, unified `tier0_prescreen -> full_pack` reservation with resolved `pack_dir` identity & monotonic campaign-wide `assigned_study_index_s`, canonicalized fingerprint dedupe, persistent latched hard family cooling enforced in `reserve()`, governance events (`FAMILY_UNLOCKED`, `PIPELINE_MUTATION`, `AUTOPSY_COMPLETED`, `RETROSPECTIVE_COMPLETED`), Active-Tier UCB1 `80/20` frontier, and `RESEARCH_PRIORS.md` distillation | `BLOCKED_*` verdicts never poison scientific streaks or mutation queues; zero exam/holdout/live outcomes in Stage-1 memory |
| `recursive.py` | Dev-train-only `build_yield_scorecard` / `render_scorecard_markdown` (funnel hygiene, metered-cohort token yield + coverage, single-counted wasted compute, separated scientific mutation & operational block alerts, near-miss autopsy & retrospective queues) and strictly lead-only, read-only `evaluate_lead_overfit_brake` (`exam-brake`) | `exam-brake` denies execution in worker env or on repo-internal exam paths, enforces strict 4-event exam allowlist, and emits coarse aggregate stats only |

## 4. Standard verification commands

`preflight --dataset` is a zero-scan diagnostic. On the host, `preflight --batch-dir "$BATCH_DIR" --assignment "$ASSIGNMENT"`
verifies the frozen assignment without writing to the ledger. Both reservation stages require those
two paths and repeat the check. Follow the [dispatch procedure](../../../research/harness/PLAYBOOK.md).
Set assignment `venue` and `reserve --venue` to `kalshi` for `kalshi_eye` or `polymarket_us` for
`pmdata_polymarket_us`. Both `iem_asos_1m` and `iem_cli` require verified `standard_utc_offset_minutes`.
Each assignment failure records one operational block. Preserve the guard exit code and do not call
`record-block` or `complete` for that attempt.

```bash
# Portable governance tests, then required local producer, sandbox, oracle and full suites
export PYTHONPATH=research/harness/src
python3 -B scripts/run_ci_suites.py harness
HUB_PY=/mnt/data/market-data/.venv/bin/python
"$HUB_PY" -B scripts/run_ci_suites.py harness test_staging_preflight.py
"$HUB_PY" -B scripts/run_ci_suites.py harness test_accelerator_parity.py
"$HUB_PY" -B -m unittest discover -s research/harness/tests

# Sandbox shell syntax and read-only literature query check
bash -n research/harness/scripts/sandbox.sh
python3 -B research/harness/scripts/query_papers_ro.py stats

# Zero-scan preflight, pre-code mechanism gate, telemetry verify, trace parity, pack & ledger checks
PYTHONPATH=research/harness/src python3 -B -m pm_harness preflight --batch-dir <batch> --dataset <ds>
PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>
PYTHONPATH=research/harness/src python3 -B -m pm_harness verify-telemetry <profile.json> --expected-sha256 <sha>
PYTHONPATH=research/harness/src python3 -B -m pm_harness compare-traces <expected.jsonl> <actual.jsonl>
PYTHONPATH=research/harness/src python3 -B -m pm_harness verify-pack research/packs/<pack>
PYTHONPATH=research/harness/src python3 -B -m pm_harness verify-ledger <path/to/trials.jsonl>
PYTHONPATH=research/harness/src python3 -B -m pm_harness scorecard --ledger <dev_trials.jsonl> --markdown
PYTHONPATH=research/harness/src python3 -B -m pm_harness exam-brake --dev-ledger <dev_trials.jsonl> --exam-ledger <external_exam_ledger.jsonl> --markdown
```
