# Prediction-Markets Offline Research Harness (`research/harness`)

Offline research, governance, and backtesting harness for **Kalshi (Events + Perpetuals)**, **Polymarket
US (`QCX LLC`)**, and **Crypto.com Exchange US**, completely isolated from production crates (`platform/`,
`venues/`, `strategies/`).

## Hybrid Architecture (Speed + Parity + Zero Bloat)

| Layer | Technology | Role & Scope |
|---|---|---|
| **1. Binary-Book Replay & Fee Helper** (`research/engine/`) | Zero-dependency compiled Rust (`pm-replay`) | Streams packed 32-byte L2/trade/signal frames for a single binary market book; exact integer micro-dollar (`i64`/`i128`) post-Dec-31 Kalshi/PM US fees and taker depth-walk VWAP. Trade frames only increment a counter while signal frames generate fills (walking depth for takers, assuming full fill for passive makers, with no queue/cancel model); unresolved markouts are omitted from horizon means (returning `0` only when none resolve) — require separate maker-fill, latency, cancellation, and markout-coverage evidence (`--bench` measures synthetic level deltas only) |
| **2. Columnar Lake Scanner** | DuckDB C++ SIMD engine | Scans Parquet archives under `/mnt/data/market-data/local/` (`Kalshi Eye`, `PMData Polymarket US + Chainlink`, `TickFoundry`, `The Odds API`, `CME 1s`, `Dukascopy`, `ThetaData/SPXW`, `Binance 1m`, `weather`, `macro`) against host-staged, independently verified stage batches (`TZ=UTC`) |
| **3. Control Plane, Replay & Governance** (`research/harness/src/pm_harness/`) | Pure Python stdlib (`< 2s` CI) | Registered-root 3-way split validation (`firewall.py`), zero-scan coverage gate (`preflight.py`), exact `Decimal` venue fees/payoffs (`venue_physics.py`), deterministic L2/FIFO maker/markout replay (`replay.py`), account-level isolated-margin/cap replay (`portfolio.py`), outcome-blind mechanical telemetry compiler (`telemetry_physics.py`), content-addressed `EvidenceEnvelope` + hash-chained `TrialLedger` (`evidence.py`), active-tier UCB1 + hard-cooling campaign ledger (`ledger.py`), recursive dev-only yield scorecard & lead-only coarse exam conversion monitor (`recursive.py`), exact single-pass circular-block joint inference + simplex Kelly (`stats.py`), and `REGISTRATION.sha256` lock + causality/golden-trace parity (`registration.py`) |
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
- `research/harness/tests/` — deterministic pure-Python unit tests (zero external data or network).
- `research/engine/` — standalone Rust binary-book replay & fee helper (`pm-replay`).
- `research/packs/_template/` — copyable causal strategy pack template.

## Quick Commands

### Host-only coordinator & CI commands (no market-data reads)

```bash
# Run deterministic pure-Python harness unit suite (<0.5s; zero external data)
PYTHONPATH=research/harness/src python3 -B -m unittest discover -s research/harness/tests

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
