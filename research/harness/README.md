# Prediction-Markets Offline Research Harness (`research/harness`)

Offline research, governance, and backtesting harness for **Kalshi (Events + Perpetuals)**, **Polymarket
US (`QCX LLC`)**, and **Crypto.com Exchange US**, completely isolated from production crates (`platform/`,
`venues/`, `strategies/`).

## Hybrid Architecture (Speed + Parity + Zero Bloat)

| Layer | Technology | Role & Scope |
|---|---|---|
| **1. Binary-Book Replay & Fee Helper** (`research/engine/`) | Zero-dependency compiled Rust (`pm-replay`) | Streams packed 32-byte L2/trade/signal frames for a single binary market book; exact integer micro-dollar (`i64`/`i128`) post-Dec-31 Kalshi/PM US fees and taker depth-walk VWAP. Trade frames only increment a counter while signal frames generate fills (walking depth for takers, assuming full fill for passive makers, with no queue/cancel model); unresolved markouts are omitted from horizon means (returning `0` only when none resolve) — require separate maker-fill, latency, cancellation, and markout-coverage evidence (`--bench` measures synthetic level deltas only) |
| **2. Columnar Lake Scanner** | DuckDB C++ SIMD engine | Scans Parquet archives under `/mnt/data/market-data/local/` (`Kalshi Eye`, `PMData Polymarket US + Chainlink`, `TickFoundry`, `The Odds API`, `CME 1s`, `Dukascopy`, `ThetaData/SPXW`, `Binance 1m`, `weather`, `macro`) against host-staged, independently verified stage batches (`TZ=UTC`) |
| **3. Control Plane, Replay & Governance** (`research/harness/src/pm_harness/`) | Python with portable governance checks and host-only PyArrow and DuckDB projections | Registered-root 3-way split validation (`firewall.py`), zero-scan coverage gate (`preflight.py`), exact `Decimal` venue fees/payoffs (`venue_physics.py`), deterministic L2/FIFO maker/markout replay (`replay.py`), account-level isolated-margin/cap replay (`portfolio.py`), outcome-blind mechanical telemetry compiler (`telemetry_physics.py`), content-addressed `EvidenceEnvelope` + hash-chained `TrialLedger` (`evidence.py`), active-tier UCB1 + hard-cooling campaign ledger (`ledger.py`), recursive dev-only yield scorecard & lead-only coarse exam conversion monitor (`recursive.py`), exact single-pass circular-block joint inference + simplex Kelly (`stats.py`), and `REGISTRATION.sha256` lock + causality/golden-trace parity (`registration.py`) |
| **4. Positive-Allowlist Sandbox & Literature RAG** (`research/harness/scripts/`) | `sandbox.sh` (`bwrap` + `systemd-run` + `flock`) + `query_papers_ro.py` | Constructs a strict **positive-allowlist** filesystem namespace (never mounting host `/` or probing forbidden paths), exposing ONLY OS runtime, `.venv`, read-only repo code, the approved `<batch>/<stage>/`, `<stage>.duckdb` (plus optional `pmticks_<stage>` and frozen `execution_physics.v1`), the nominated writable `--pack`, and read-only `~/git/academic-papers/rag/academic.db` (`ACADEMIC_PAPERS_DB`); isolates network/PID (`--unshare-net --unshare-pid`), applies cgroup caps (`CPUQuota=400%`, `MemoryMax=8G`, `MemorySwapMax=0`) when available, and enforces `PM_HARNESS_MIN_DISK_GIB` (`>= 255 GiB`) / `PM_HARNESS_MIN_MEM_GIB` |

## Directory Layout

- `research/memory/RESEARCH_PRIORS.md` — shared design-slice memory pinned with `## How Our Live Alpha Works` (`< 80` lines, enforced `<= 79`, `dev_train`-only), top untested `<= 2`-parameter hypotheses, closed dead ends, and distilled round lessons.
- `research/memory/ALPHA_ANATOMY.md` — full verified design-slice (`<= 2026-11-30`) baseline Alpha Anatomy forensic study and living refresh protocol.
- `research/harness/configs/datasets.json` — canonical local dataset roots and 3-way split boundaries (`dev_train`, `private_exam`, `sealed_holdout`).
- `research/harness/configs/venue_physics.json` — post-Dec-31 standard venue fees, settlement averaging windows, markout ceilings, and impact constants.
- `research/harness/configs/aum_tiers.json` — Tier 0 (`$3k`) through Tier 5 (`$300M`) capital allocations / domestic caps, active-tier `authorized_families`, correlation caps, and closed dead-ends registry.
- `research/harness/src/pm_harness/` — core Python governance, statistics, firewall, registration, and campaign ledger package.
- `research/harness/scripts/sandbox.sh` — isolated execution wrapper (`bwrap` + `systemd-run`).
- `research/harness/scripts/query_papers_ro.py` — immutable read-only FTS5 literature search.
- `research/harness/tests/` — portable governance tests and mandatory host integration tests with synthetic sources.
- `research/engine/` — standalone Rust binary-book replay & fee helper (`pm-replay`).
- `research/packs/_template/` — copyable causal strategy pack template.

## Assignment evidence

The [coordinator procedure](PLAYBOOK.md#phase-0--alpha-anatomy-mechanism-first-gate--pre-registration)
uses `hub_stage.py build --stage dev_train`. Only the host receives the completion receipt. Freeze a
JSON object before inspecting outcomes. The assignment digest is SHA-256 of the compact, key-sorted
UTF-8 JSON, including all explicit options. The preflight digest covers the original stage manifest
bytes, including whitespace.

| Fields | Meaning |
|---|---|
| `batch_id`, `preflight_sha256`, `trial_id`, `pack_id`, `venue`, `screen_stage` | Match the published batch and proposed reservation exactly. Use `kalshi` for `kalshi_eye` and `polymarket_us` for `pmdata_polymarket_us` in both `venue` and `reserve --venue`. The stage is `tier0_prescreen` or `full_pack`. |
| `dataset`, `mode`, `contracts`, `windows` | Use `kalshi_eye` or `pmdata_polymarket_us`, `maker` or `taker`, a nonempty list of exact tickers or slugs, and a list of windows. Each window has integer UTC nanoseconds `start_ns` inclusive and `end_ns` exclusive. An optional `contracts` list restricts a window to part of the universe. |
| `tables`, `series`, `sports`, `min_days`, `min_days_per_half`, `require_official_settlement` | Optional coverage requirements. Book, contract terms and fee evidence are mandatory. Makers also require positive v1 series overlap and exact book and trade evidence on every required contract day. Only disable settlement for an assignment that does not use settlement labels. |
| `coverage` | Optional extra coverage for registered sources. Each object requires `dataset` and `tables` and may specify `series`, `sports` and `min_days`. Required Parquet views must match the catalog and staged files. Keep executable weather requirements in `weather`. |
| `weather` | List each required source, variable, station list (`stations`) and `decision_ns`. Forecasts also specify `model`, `first_issue_ns`, `last_issue_ns`, `issue_step_ns`, `required_leads_ns` and `expiry_ns`. Both `iem_asos_1m` and `iem_cli` require `climate_date` and the station's verified fixed `standard_utc_offset_minutes`. Supply `observation_end_ns` for `iem_asos_1m` only. |

For a complete synthetic assignment see [the publisher integration](tests/test_staging_preflight.py).
The fast `preflight --dataset` checks the manifest only. The host command
`preflight --batch-dir "$BATCH_DIR" --assignment "$ASSIGNMENT"` runs the reservation evidence checks
read-only. Both the CLI and Python `CampaignLedger.reserve` require the two paths and recheck the
assignment. A rejected assignment returns a single safe operational reason and consumes no study index.
Governance errors and failed ledger writes remain separate errors.

Kalshi listing evidence uses `ts_recv` when present. Without it, the dated markets partition must
show the listing by the first window's UTC day. That date cannot prove an intraday receipt time.
For Polymarket US, enriched terms require a receipt by the first decision. Physical PMData
market and recording intervals must both cover the requested windows.
The fee check treats `moneyline`, `spreads`, `totals` and `straight` as non-combo markets.
Other types require an explicit `is_combo` flag. Conflicting fee evidence blocks the assignment.
Metadata checks use the exact published UTC units. Converting microseconds to nanoseconds cannot
recover sub-microsecond details discarded during staging. Execution clocks require native nanoseconds.

## Replay and weather helpers

Keep these helpers in verification until independent parity checks pass, source availability is
verified and representative cold and warm runs show time savings from staging through screening.
Continue to require assignment checks for every reservation.

Inside the sandbox, bind `BatchContext` to `approved_batch_id` and `expected_preflight_sha256`.
Its `replay_events` projects one contract and its initialization and tail from the catalog's concrete
files. `l2_stream.receipt_frames` groups exact Arrow nanosecond clocks before publishing immutable books.
Use `frame.eligible` at decision and arrival. `replay_makers` supports one working order per scenario
and contract, with separate mutually exclusive variants. Supply actual book stream end and explicit
age limits. Pass all complete book states, including invalid ones, to `maker_markouts` and call
`check_ceilings` on the result. Keep stricter registered coverage requirements.

`weather` aligns fixed standard-time days, five consecutive ASOS minutes and coherent forecast
vintages. Check the frozen station, issue and lead grid separately from per-revision availability.
Use verified release and receipt evidence only. Missing historical receipts block executable use.
Official settlements and later CLI reports stay separate from decision features.

## Quick Commands

### Host coordinator and verification commands

```bash
# Portable governance checks
PYTHONPATH=research/harness/src python3 -B scripts/run_ci_suites.py harness

# Local producer, sandbox, parity, timing and complete harness tests
export PYTHONPATH=research/harness/src
HUB_PY=/mnt/data/market-data/.venv/bin/python
"$HUB_PY" -B -m unittest discover -s research/harness/tests -p 'test_staging_preflight.py'
"$HUB_PY" -B -m unittest discover -s research/harness/tests -p 'test_accelerator_parity.py'
"$HUB_PY" -B -m unittest discover -s research/harness/tests

# Build, test, and run synthetic level-delta microbenchmark on standalone Rust helper (per-worktree target dir)
CARGO_TARGET_DIR=/mnt/data/cargo-target/<worktree> cargo test --locked --manifest-path research/engine/Cargo.toml
CARGO_TARGET_DIR=/mnt/data/cargo-target/<worktree> cargo run --locked --release --manifest-path research/engine/Cargo.toml -- --bench 5000000

# Host coordinator frontier brief, yield scorecard, governance & reservation / completion commands
# (Set PM_RESEARCH_LEDGER to the continuing host campaign ledger across worktrees)
PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --markdown
PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --write /tmp/FRONTIER_BRIEF.md
PYTHONPATH=research/harness/src python3 -B -m pm_harness scorecard --markdown
PYTHONPATH=research/harness/src python3 -B -m pm_harness scorecard --write /tmp/RESEARCH_YIELD_SCORECARD.md
# Lead-only, read-only coarse conversion monitor (exam ledger MUST reside outside repository root)
PYTHONPATH=research/harness/src python3 -B -m pm_harness exam-brake --dev-ledger <dev_trials.jsonl> --exam-ledger <external_exam_ledger.jsonl> --markdown
```

### Sandboxed worker & market-data commands

```bash
# Query the read-only academic papers library inside sandbox.sh
research/harness/scripts/sandbox.sh --mode=quick --stage=dev_train -- \
  python3 -B research/harness/scripts/query_papers_ro.py research-brief --query "EMOS weather calibration binary options"

# Validate pre-code Explain-the-Mechanism-First gate, fees, capacity, or firewall rules inside sandbox.sh
research/harness/scripts/sandbox.sh --mode=quick --stage=dev_train -- \
  python3 -B -m pm_harness check-mechanism research/packs/<pack>
research/harness/scripts/sandbox.sh --mode=quick --stage=dev_train -- \
  python3 -B -m pm_harness fee-calc --venue kalshi --role taker --contracts 100 --price 0.50
research/harness/scripts/sandbox.sh --mode=quick --stage=dev_train -- \
  python3 -B -m pm_harness capacity --edge-bps 80 --daily-vol-pct 50 --daily-volume-usd 1000000
research/harness/scripts/sandbox.sh --mode=quick --stage=dev_train -- \
  python3 -B -m pm_harness check-firewall dev_train /mnt/data/market-data/local/prediction-markets/kalshi-eye/data/book_l2/date=2026-11-20/foo.parquet
```
