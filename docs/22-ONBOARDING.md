# 22 — Local Onboarding Guide

> See [`_BASELINE.md`](_BASELINE.md) for the Rust toolchain pin and acceptance gate.
> See [`.env.example`](../.env.example) for the canonical env-var list with inline descriptions.

This guide covers everything needed to run the system locally: toolchain install, environment configuration, startup sequence, and first-run recipes.

Legacy bootstrap `fetch`, `backfill`, `all`, no-argument and positional-TOML forms are
retired (#842). Provision through [docs/26's seeded schema-two procedure](26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md#155-minute-loop-seeded-cache-switch-and-revert),
with a complete seed-wallet file and verified finalized format-three drops source.
`polymarket_concurrency`, `skip_trade_fetch`, `backfill_limit` and `fetch_resolutions`
(and their `PE_BOOTSTRAP_*` environment names, aliases and defaults) remain accepted but inert.
Set `PE_BOOTSTRAP_LEADERBOARD_TOP_N=0` for discovery. The `resolutions` command runs
independently of `PE_BOOTSTRAP_FETCH_RESOLUTIONS`.

## Prerequisites

### Rust toolchain

```bash
rustup toolchain install 1.95.0
rustup override set 1.95.0   # optional: pins this directory
rustc --version              # must print "rustc 1.95.0 ..."
```

### Cargo tools

```bash
cargo install cargo-nextest   # fast test runner (required by gate)
cargo install cargo-deny      # dependency policy (required by gate)
cargo install cargo-audit     # advisory check (required by gate)
```

All three are also installed automatically in CI via `taiki-e/install-action`.

### External accounts (for data ingestion)

| Account | Purpose | Free tier |
|---|---|---|
| [Dune Analytics](https://dune.com) | Wallet discovery SQL | 2,500 credits/month |

Polymarket CLOB credentials are only needed for live order submission (not bootstrap). Market resolutions come from the public CLOB `/markets?closed=true` endpoint (key-free, #369) — no Polygon RPC / Alchemy account is required.

## Environment configuration

```bash
cp .env.example .env
# Open .env and fill in every [required] field.
```

`.env` is excluded from git (see `.gitignore`). Never commit real credentials.

### Full env-var catalogue

Variables are grouped by binary. Required fields are marked **[req]**.

#### Both binaries

| Variable | Description | Required | Default |
|---|---|:---:|---|
| `RUST_LOG` | Log level filter (e.g. `info`, `debug`, `pe_bootstrap=debug`) | | `warn` |

#### pe-bootstrap

| Variable | Description | Required | Default |
|---|---|:---:|---|
| `PE_WALLET_SOURCE` | Wallet discovery source (`dune`) | **[req]** | — |
| `PE_DUNE_API_KEY` | Dune Analytics API key | **[req]** | — |
| `PE_DUNE_NAMESPACE` | Dune query namespace (your username) | **[req]** | — |
| `PE_DUNE_SIM_API_KEY` | Second Dune key for activity queries | | same as `PE_DUNE_API_KEY` |
| `PE_BOOTSTRAP_OUTPUT` | Path for bootstrap SQLite output | **[req]** | — |
| `PE_BOOTSTRAP_CACHE_PATH` | Path for wallet cache SQLite | **[req]** | — |
| `PE_BOOTSTRAP_WALLET_SET_PATH` | Path for wallet set JSON | **[req]** | — |
| `PE_BOOTSTRAP_FETCH_RESOLUTIONS` | Inert after #842; standalone `resolutions` runs independently | | `0` |
| `PE_BOOTSTRAP_SKIP_TRADE_FETCH` | Inert after #842; retained config compatibility | | `0` |
| `PE_BOOTSTRAP_DUNE_MIN_MARKETS` | Min distinct resolved markets for Dune seed | | `15` |
| `PE_BOOTSTRAP_DUNE_MIN_WIN_RATE_PCT` | Min win rate % for Dune seed | | `95` |
| `PE_BOOTSTRAP_DUNE_ACTIVE_DAYS` | Recency window days for Dune seed | | `30` |
| `PE_BOOTSTRAP_DUNE_MAX_AVG_HOURS` | Max avg hours-to-resolution for Dune seed | | `72` |
| `PE_BOOTSTRAP_MIN_CLOSED_TRADES` | Post-filter: min closed trades | | `20` |
| `PE_BOOTSTRAP_MIN_WIN_RATE_PCT` | Post-filter: min win rate (0–1) | | `0.50` |
| `PE_BOOTSTRAP_AUDIT_WINDOW_DAYS` | Audit window for post-filter | | `180` |
| `PE_BOOTSTRAP_POST_FILTER_ACTIVE_DAYS` | Activity recency window (post-filter) | | `30` |
| `PE_BOOTSTRAP_POST_FILTER_MAX_AVG_HOURS` | Max avg hours-to-resolution (post-filter) | | `72` |
| `PE_BOOTSTRAP_POLYMARKET_CONCURRENCY` | Parallel Polymarket API requests | | `4` |
| `PE_WALLET_FROM_BLOCK` | Start block for on-chain scan | | `0` |
| `PE_WALLET_TO_BLOCK` | End block for on-chain scan | | `latest` |
| `PE_SEED_AS_OF_DATES` | Comma-separated ISO dates for leaderboard snapshots | | current date |
| `PE_GAMMA_BASE_URL` | Gamma API base URL override | | production URL |

#### Live credential custody

Ordinary `pe-service` has a #508 per-account live path that starts with modes off until the owner requests live_tiny. Its credentials
are age-sealed per-account bundles in Supabase; only the service-scoped age identity arrives through
systemd `LoadCredential=`. They are not environment variables. The isolated V2 canary keeps its own
root-owned systemd credentials and remains inactive. See
[`35-PE-SERVICE-DEPLOY-RUNBOOK.md`](35-PE-SERVICE-DEPLOY-RUNBOOK.md) and
[`36-POLYMARKET-V2-CANARY-RUNBOOK.md`](36-POLYMARKET-V2-CANARY-RUNBOOK.md); never place either
path's live credentials in the ordinary `.env`.

## Startup sequence

The binaries have a dependency order:

```
1. pe-bootstrap  (reads from Polymarket)
       ↓  writes wallet_cache.db
2. pe-service    (reads wallet_cache.db; streams live Polymarket events)
```

## First-run recipes

### Paper trading

Paper mode runs the strategy logic end-to-end against live Polymarket data but emits no real orders. `leader_follow` defaults to paper after fresh bootstrap — no config change required.

```bash
# Complete the seeded schema-two procedure in docs/26 first, including seed and drops-source prerequisites.

# Then start the service (paper is the default mode for leader_follow):
cargo run --release --bin pe-service

# Monitor: RUST_LOG=info logs every signal and its paper outcome.
```

Paper mode is the default for `leader_follow` after fresh bootstrap. The owner uses **Request mode**
for ordinary live accounts; paper qualification and walk-forward reports measure performance.

### Install the inactive canary

The implementation workflow may build and install the disabled unit only. It does not authorize
wallet creation, funding, allowance mutation, arming, or a POST. Follow the artifact and
permission checks in [`36-POLYMARKET-V2-CANARY-RUNBOOK.md`](36-POLYMARKET-V2-CANARY-RUNBOOK.md).

## Acceptance gate

Before pushing, `python3 scripts/run_ci_suites.py local` must exit 0 (see `AGENTS.md`). Its Rust part is:

```bash
rustc --version | grep -F '1.95.0'
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo nextest run --workspace --all-features   # unit + integration + scenario
cargo deny check
cargo audit
cargo metadata --locked --format-version 1 > /dev/null
```

Single-test repro: `cargo nextest run -p <crate> <test_name>`.
