# prediction-markets

We research systematic trading strategies for **Kalshi (Events and Perpetuals)**, **Polymarket US**,
and **Crypto.com Exchange US** using local market data (`/mnt/data/market-data/local/`), isolated
evaluation stages, and offline replay (`research/`).

The legacy Polymarket International 15-minute wallet copy-trading system (`strategies/copy-trade/`,
`site/`, Forge ranking, and merlin monitoring) is **intentionally switched off (owner, 2026-12-24)**:

1. A ranking loop on Forge reads wallet trading history, simulates delayed copies, and publishes batches to Supabase.
2. `pe-service` on the trading server follows passing wallets on paper and, for armed accounts, live.
3. `site/` shows results, settings, and accounts; merlin runs monitoring and missed-copy checks.

## Read next

| For | Read |
|---|---|
| Rules for working here, for people and coding agents | [AGENTS.md](AGENTS.md) |
| Programs, hosts, data and crates | [architecture](docs/architecture.md) |
| Whom we follow, what we copy, what stops us | [copy-trade strategy](strategies/copy-trade/docs/strategy.md) |
| Running the ranking loop | [ranking runbook](strategies/copy-trade/docs/ranking-runbook.md) |
| Running the trading service, the watchdog and live accounts | [service runbook](strategies/copy-trade/docs/service-runbook.md) |
| The website | [site/README.md](site/README.md), [deploying it](site/deploy/README.md) |
| Polymarket and the other services we call | [sources](docs/sources.md) |
| The separate live test program | [canary runbook](strategies/copy-trade/docs/canary-runbook.md) |
| Research workspace for new venues and strategies | [research/README.md](research/README.md) |
| A word you don't know | [the glossary](docs/glossary.md) |

## Set up a development machine (root workspace and CI)

You need Linux, a clone with the full history (one test reads an old commit), Docker, `rustup`, `psql`,
`sqlite3`, `jq`, Python 3.11, `gh` for pull requests and, for the website, Node 24. Give each worktree its
own build directory on the large disk (`export CARGO_TARGET_DIR=/mnt/data/cargo-target/<worktree>`). Then:

```bash
rustup toolchain install 1.95.0 --component rustfmt,clippy
cargo install cargo-nextest cargo-deny cargo-audit
cargo install cross b3sum     # only to build for Forge, and for the live test program
python3.11 -m venv .venv-analysis
.venv-analysis/bin/pip install -r scripts/requirements.txt
.venv-analysis/bin/python -c "import duckdb; duckdb.connect().execute('INSTALL sqlite_scanner')"
```

Run the tests of one crate, the standalone research replay engine, or every check that GitHub would run for
what your branch has changed and committed:

```bash
cargo nextest run -p pe-risk-engine
cargo test --locked --manifest-path research/engine/Cargo.toml
.venv-analysis/bin/python scripts/run_ci_suites.py local
```

Offline research isolation and Day-0 recorders (`research/`) additionally need `bwrap` (bubblewrap) for
`research/harness/scripts/sandbox.sh`, `pyarrow` and `duckdb` (available in
`/mnt/data/market-data/.venv/bin/python`), plus `cryptography` and `websockets` (installed separately for
live WebSocket recorders and auth tests); see [research/harness/README.md](research/harness/README.md).

The tests need no accounts or keys. [.env.example](.env.example) lists root service variables,
[site/.env.example](site/.env.example) lists website variables, and offline recorders read credentials
outside git from `~/.config/prediction-markets/recorders.env`. There is no way to try the whole copy-trade
system on a laptop: `pe-service` refuses to start without a complete set of settings and rankings in Supabase.

## Folders

| Folder | Content |
|---|---|
| `platform/` | shared venue- and strategy-agnostic Rust crates |
| `venues/` | exchange adapters, one folder per venue (`venues/polymarket-intl/` today) |
| `strategies/` | strategy-specific crates, pipelines, schemas, deploys, monitoring and runbooks (`strategies/copy-trade/`, switched off) |
| `research/` | offline US multi-venue strategy research harness, memory, Day-0 recorders, and standalone Rust replay engine |
| `scripts/` | repository-wide CI, document, skill and SQL hygiene checks |
| `site/` | the website |
| `smoke-test/` | the settings file `pe-service` starts with |
| `third_party/` | Polymarket's order-signing library, with our reviewed changes |
| `data/` | small archived research results; large data never goes into git |
