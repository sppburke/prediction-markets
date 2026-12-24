# prediction-markets

We look for Polymarket wallets that win on 15-minute markets and copy their first buys, on paper and, for
accounts the owner has armed, with real money.

1. A loop on a small computer called Forge reads the trading history of the wallets it knows, simulates
   copying them a moment later, and publishes a ranking.
2. `pe-service`, a Rust program on a trading server, follows the wallets that passed every test, copies their
   first buys and holds each one until its market settles.
3. A website shows the results and holds the settings and accounts. A small program on a third machine warns
   the owner when any of this stops working.

## Read next

| For | Read |
|---|---|
| Rules for working here, for people and coding agents | [AGENTS.md](AGENTS.md) |
| Programs, hosts, data and crates | [docs/16](docs/16-RUST-WORKSPACE-ARCHITECTURE.md) |
| Whom we follow, what we copy, what stops us | [docs/19](docs/19-WINNER-FOLLOW-STRATEGY.md) |
| Running the ranking loop | [docs/26](docs/26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md) |
| Running the trading service, the watchdog and live accounts | [docs/35](docs/35-PE-SERVICE-DEPLOY-RUNBOOK.md) |
| The website | [site/README.md](site/README.md), [deploying it](site/deploy/README.md) |
| Polymarket and the other services we call | [docs/15](docs/15-SOURCES.md) |
| The separate live test program | [docs/36](docs/36-POLYMARKET-V2-CANARY-RUNBOOK.md) |
| A word you don't know | [the glossary](docs/_GLOSSARY.md) |

## Set up a development machine

You need Linux, a clone with the full history (one test reads an old commit), Docker, `rustup`, `psql`,
`sqlite3`, `jq`, Python 3.11, `gh` for pull requests and, for the website, Node 24. Then:

```bash
rustup toolchain install 1.95.0 --component rustfmt,clippy
cargo install cargo-nextest cargo-deny cargo-audit
cargo install cross b3sum     # only to build for Forge, and for the live test program
python3.11 -m venv .venv-analysis
.venv-analysis/bin/pip install -r scripts/requirements.txt
.venv-analysis/bin/python -c "import duckdb; duckdb.connect().execute('INSTALL sqlite_scanner')"
```

Run the tests of one crate, or every check that GitHub would run for what your branch has changed and committed:

```bash
cargo nextest run -p pe-risk-engine
.venv-analysis/bin/python scripts/run_ci_suites.py local
```

The tests need no accounts or keys. [.env.example](.env.example) lists what the programs themselves need. There
is no way to try the whole system on a laptop: `pe-service` refuses to start without a complete set of settings
and rankings in Supabase.

## Folders

| Folder | Content |
|---|---|
| `crates/` | the Rust programs and libraries |
| `scripts/` | ranking, operations, database schema, and the test runner |
| `scripts/deploy/`, `scripts/paper_reset/` | putting releases into production; resetting the paper results |
| `site/` | the website |
| `deploy/` | system units and lists the hosts need |
| `smoke-test/` | the settings file `pe-service` starts with |
| `third_party/` | Polymarket's order-signing library, with our reviewed changes |
| `data/` | small archived research results; large data never goes into git |
