# Prediction-Markets Offline Research Harness (`research/harness`)

Offline research, governance, and backtesting harness for **Kalshi (Events + Perpetuals)**, **Polymarket
US (`QCX LLC`)**, and **Crypto.com Exchange US**, completely isolated from production crates (`platform/`,
`venues/`, `strategies/`).

## Hybrid Architecture (Speed + Parity + Zero Bloat)

| Layer | Technology | Role & Scope |
|---|---|---|
| **1. Binary-Book Replay & Fee Helper** (`research/engine/`) | Zero-dependency compiled Rust (`pm-replay`) | Streams packed 32-byte L2/trade/signal frames for a single binary market book; exact integer micro-dollar (`i64`/`i128`) post-Dec-31 Kalshi/PM US fees and taker depth-walk VWAP. Trade frames only increment a counter while signal frames generate fills (walking depth for takers, assuming full fill for passive makers, with no queue/cancel model); unresolved markouts are omitted from horizon means (returning `0` only when none resolve) — require separate maker-fill, latency, cancellation, and markout-coverage evidence (`--bench` measures synthetic level deltas only) |
| **2. Columnar Lake Scanner** | DuckDB C++ SIMD engine | Scans Parquet archives under `/mnt/data/market-data/local/` (`Kalshi Eye`, `PMData Polymarket US + Chainlink`, `TickFoundry`, `The Odds API`, `CME 1s`, `Dukascopy`, `ThetaData/SPXW`, `Binance 1m`, `weather`, `macro`) against host-staged, independently verified stage batches (`TZ=UTC`) |
| **3. Control Plane & Governance** (`research/harness/src/pm_harness/`) | Pure Python stdlib (`< 0.5s` CI) | Registered-root 3-way split validation (`firewall.py`), exact `Decimal` venue fees/payoffs plus float capacity/CUSUM helpers (`venue_physics.py`), content-addressed `EvidenceEnvelope` + hash-chained `TrialLedger` (`evidence.py`), campaign ledger & frontier allocator (`ledger.py`), statistical inference (`stats.py`), and `REGISTRATION.sha256` lock + causality perturbation suite (`registration.py`) |
| **4. Sandbox Wrapper & Literature RAG** (`research/harness/scripts/`) | `sandbox.sh` (`bwrap` + `systemd-run` + `flock`) + `query_papers_ro.py` | Mounts host root read-only with tmpfs masks on selected credential directories/files and configured `private_exam`/`sealed_holdout` date patterns (leaving unmasked host/raw paths readable), isolates network/PID (`--unshare-net --unshare-pid`), applies cgroup caps (`CPUQuota=400%`, `MemoryMax=8G`, `MemorySwapMax=0`) when both `systemd-run --user` and `bwrap` are available, checks `PM_HARNESS_MIN_DISK_GIB` / `PM_HARNESS_MIN_MEM_GIB`, and grants read-only SQLite FTS5 access to `~/git/academic-papers/rag/academic.db`. Always stage and verify daily stage-only batches rather than relying on `sandbox.sh` alone for split enforcement |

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

# Host coordinator frontier brief & reservation / completion commands
PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --markdown
PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --write /tmp/FRONTIER_BRIEF.md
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
