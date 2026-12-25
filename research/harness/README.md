# Prediction-Markets Offline Research Harness (`research/harness`)

High-throughput, fail-closed offline research and backtesting harness for **Kalshi (Events + Perpetuals)**,
**Polymarket US (`QCX LLC`)**, and **Crypto.com Exchange US**, completely isolated from production crates
(`platform/`, `venues/`, `strategies/`).

## Hybrid Architecture (Speed + Parity + Zero Bloat)

| Layer | Technology | Role |
|---|---|---|
| **1. Streaming L2 Replay Core** (`research/engine/`) | Zero-dependency compiled Rust (`pm-replay`) | Streams packed 32-byte L2/trade/signal frames at 10M–50M+ ticks/s in `< 50 MB` RAM; exact integer micro-dollar (`i64`/`i128`) post-Dec-31 venue fees, L2 book-walk VWAP, and latency/markout replay matching production `rust_decimal` arithmetic |
| **2. Columnar Lake Scanner** | DuckDB C++ SIMD engine | Scans hundreds of GB of Parquet under `/mnt/data/market-data/local/` (`Kalshi Eye`, `PMData Polymarket US + Chainlink`, `TickFoundry`, `The Odds API`, `CME 1s`, `Dukascopy`, `ThetaData/SPXW`, `Binance 1m`) with predicate pushdown and strict `dev_train` date filters |
| **3. Control Plane & Governance** (`research/harness/src/pm_harness/`) | Pure Python stdlib (`< 0.5s` CI) | Fail-closed 3-way split firewall (`firewall.py`), exact `Decimal` venue fee/capacity/markout/CUSUM verifier (`venue_physics.py`), content-addressed `EvidenceEnvelope` + hash-chained `TrialLedger` (`evidence.py`), campaign ledger & frontier allocator (`ledger.py`), statistical inference (`stats.py`), and cryptographic `REGISTRATION.sha256` lock + causality suite (`registration.py`) |
| **4. Kernel Sandbox & Literature RAG** (`research/harness/scripts/`) | `sandbox.sh` (`bwrap` + `systemd-run` + `flock`) + `query_papers_ro.py` | Enforces `--unshare-net`, `CPUQuota=400%`, `MemoryMax=8G`, `MemorySwapMax=0`, `/mnt/data >= 255 GiB` disk floor, credential/holdout masking, and read-only SQLite FTS5 access to `~/git/academic-papers/rag/academic.db` |

## Directory Layout

- `research/memory/RESEARCH_PRIORS.md` — shared design-slice memory pinned with `## How Our Live Alpha Works` (`<= 80` lines, `dev_train`-only), top untested `<= 2`-parameter hypotheses, closed dead ends, and distilled round lessons.
- `research/memory/ALPHA_ANATOMY.md` — full verified design-slice (`<= 2026-11-30`) baseline Alpha Anatomy forensic study and living refresh protocol.
- `research/harness/configs/datasets.json` — canonical local dataset roots and 3-way split boundaries (`dev_train`, `private_exam`, `sealed_holdout`).
- `research/harness/configs/venue_physics.json` — post-Dec-31 standard venue fees, settlement averaging windows, markout ceilings, and impact constants.
- `research/harness/configs/aum_tiers.json` — Tier 0 (`$3k`) through Tier 5 (`$300M+`) capital allocations, correlation caps, and closed dead-ends registry.
- `research/harness/src/pm_harness/` — core Python governance, statistics, firewall, registration, and campaign ledger package.
- `research/harness/scripts/sandbox.sh` — kernel-enforced isolation wrapper.
- `research/harness/scripts/query_papers_ro.py` — immutable read-only FTS5 literature search.
- `research/harness/tests/` — deterministic pure-Python unit tests (zero external data or network).
- `research/engine/` — standalone Rust L2 replay & fee binary (`pm-replay`).
- `research/packs/_template/` — copyable causal strategy pack template.

## Quick Commands

```bash
# Run pure-Python harness unit tests (<0.5s)
PYTHONPATH=research/harness/src python3 -B -m unittest discover -s research/harness/tests

# Build and benchmark the standalone Rust L2 replay core (outside workspace Cargo.toml)
CARGO_TARGET_DIR=/mnt/data/cargo-target/pm-research-engine cargo test --manifest-path research/engine/Cargo.toml
CARGO_TARGET_DIR=/mnt/data/cargo-target/pm-research-engine cargo run --release --manifest-path research/engine/Cargo.toml -- --bench 5000000

# Query the read-only academic papers library
python3 -B research/harness/scripts/query_papers_ro.py research-brief --query "EMOS weather calibration binary options"

# Validate pre-code Explain-the-Mechanism-First gate & render anatomy-pinned frontier brief
PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>
PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --markdown
PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --write /tmp/FRONTIER_BRIEF.md

# Check venue fees, square-root impact capacity, or firewall rules
PYTHONPATH=research/harness/src python3 -B -m pm_harness fee-calc --venue kalshi --role taker --contracts 100 --price 0.50
PYTHONPATH=research/harness/src python3 -B -m pm_harness capacity --edge-bps 80 --daily-vol-pct 50 --daily-volume-usd 1000000
PYTHONPATH=research/harness/src python3 -B -m pm_harness check-firewall dev_train /mnt/data/market-data/local/prediction-markets/kalshi-eye/data/book_l2/date=2026-11-20/foo.parquet
```
