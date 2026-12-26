# System map

What runs where, how data moves between the parts, who owns which data, and what each crate does.

> **Production status:** Polymarket International copy trading (`pe-service`, `pe-site`, Forge ranking,
> and merlin monitoring) is **intentionally switched off (owner, 2026-12-24)**. Active work focuses on
> offline US multi-venue strategy research (`research/`) across Kalshi Events and Perpetuals, Polymarket US,
> and Crypto.com Exchange US.

[The copy-trade strategy](../strategies/copy-trade/docs/strategy.md) explains the switched-off copy-trade
rules; [the ranking runbook](../strategies/copy-trade/docs/ranking-runbook.md) and
[the service runbook](../strategies/copy-trade/docs/service-runbook.md) cover its operations;
[research/README.md](../research/README.md) covers offline research.

## Offline research architecture (`research/`)

- **Local market-data hub (`/mnt/data/market-data/local/`):** Read-only Parquet archives organized into
  Layer-1 raw vendor/recorder dumps, Layer-2 compacted daily `local/clean/`, and disposable Layer-3
  `local/batches/` workspaces. Partitioned by `research/harness/configs/datasets.json` into `dev_train`,
  lead-only `private_exam`, and single-use `sealed_holdout` (host-staged daily batches verified before
  worker dispatch; `sandbox.sh` masks selected credential paths and configured date patterns rather than
  enforcing a full allowlist filesystem).
- **Day-0 recorders (`research/recorders/`):** Read-only Kalshi WS v2, Crypto.com Exchange US spot WS,
  approval-gated Polymarket US WS (`--confirm-s19-approved`), and free US weather collectors writing atomic
  ZSTD Parquets under disk and memory guards.
- **Control plane (`research/harness/`):** Pure-Python governance package (`pm_harness`: split firewall,
  `Decimal` venue fees, capacity/CUSUM helpers, immutable evidence envelopes, hash-chained campaign ledger,
  pre-code Explain-the-Mechanism-First gate, `REGISTRATION.sha256` lock) plus `sandbox.sh` (`bwrap` +
  `systemd-run`) and read-only literature search (`query_papers_ro.py`).
- **Standalone replay engine (`research/engine/`):** Separate Rust workspace (`pm-replay`, outside the
  root `Cargo.toml`) for packed binary-book L2 replay, fees, and markouts.

## Copy-trade data flow *(switched off)*

1. **Forge ranks wallets.** `strategies/copy-trade/ranking/rank_and_push_loop.sh` runs one cycle
   (`strategies/copy-trade/ranking/rank_and_push.sh`) after
   another. `pe-bootstrap` finds wallets, reads their activity from Polymarket into a SQLite cache and checks
   that nothing it should have is missing. Two Python scripts work out which wallets were worth copying. The
   result is published to Supabase as one numbered batch, in one transaction.
2. **The service follows them.** `pe-service` on the trading server reads the surviving wallets of the
   newest batch. It starts to follow a wallet once that wallet's history and open positions are proven
   complete.
3. **It sees a buy.** The service polls every followed wallet's activity. If
   `polymarket_activity_ws_enabled` is on, `ACTIVITY_WS_READER_COUNT` websocket connections deliver trades
   sooner; polling continues as the backstop. Decision-relevant observations are written to the source event
   log before they are used (unwatched observations credit liveness without delivery).
4. **It decides.** `copy-signal-engine` classifies the trade. The service checks the market against
   Polymarket's own data and reads the order book. `kelly-sizer`, `risk-engine` and
   `strategy-winner-follow` turn that into an order intent or a recorded refusal.
5. **It copies on paper.** Each planned paper change writes a `Prepared` record to the paper log, commits
   to Supabase through one database function, and writes a `Final` record. A restart retries unmatched paper
   records (blocking startup if recovery fails).
6. **It copies live**, from the same signal and the same shared checks, for each account the owner has armed. Paper
   and every account accept or decline the copy by themselves. `execution-core` tracks live order lifecycles
   in its own live journal, signs one order, sends it once and settles doubts by looking the order up, never
   by sending again.
7. **It holds until the market settles.** A paid market credits the paper account or is redeemed on chain
   for a live one.

## Copy-trade programs and hosts *(all switched off)*

| Host | Program | What it does |
|---|---|---|
| Trading server (VPS) | `pe-service` (system unit, switched off) | everything from step 2 on; serves `/health/live`, `/health/ready` and four `/paper/*` pages |
| | `pe-site` (system unit, switched off), behind nginx | the website: results, settings, accounts; code in `site/` |
| | `pe-service-live-canary` (system unit, switched off) | [a separate test program for live orders](../strategies/copy-trade/docs/canary-runbook.md) |
| Forge (small ARM computer) | `pe-rank-loop-15m5m` (user unit, switched off) | runs `strategies/copy-trade/ranking/rank_and_push_loop.sh`, step 1 |
| | `pe-t7-trim` (timer) | weekly upkeep of the cache drive |
| merlin (small ARM computer) | `strategies/copy-trade/monitoring/pe_watchdog.py` (switched off) | tells the owner when something breaks |
| | `strategies/copy-trade/monitoring/missed_copy_check.py` (switched off) | compares the first buys of the day before in 15-minute markets with our paper copies and recorded refusals |
| Supabase | Postgres, with two scheduled jobs | refreshes the wallet statistics; removes old job history |

Rust programs are built on a development machine and copied; no production host compiles.

## Who owns which data

| Data | Where | Written by |
|---|---|---|
| Wallet activity and payouts used for ranking | SQLite cache on Forge | `pe-bootstrap` |
| The first buys worked out from them | a file beside the candidate cache while a cycle runs (`.projection-v3.jsonl`); its export is what gets ranked | `pe-bootstrap` |
| Rankings: `ranking_batches`, `ranking_entries` | Supabase | `strategies/copy-trade/ranking/push_ranking_to_supabase.py` |
| Shared settings that apply while running: `service_config` | Supabase | the website's admin page |
| Settings read at start: `smoke-test/service.toml`, `.env` | trading server | an operator |
| Wallets followed, as last published: `service_watchlist` | Supabase | `pe-service` |
| What we observed: the source event log | trading server | `pe-service` |
| Every change of paper money, before and after it happens: the paper log | trading server | `pe-service` |
| Refusals, unfinished decisions and working state: `paper_state.db` | trading server | `pe-service` |
| Paper results: `paper_fills`, `settled_markets`, `paper_bankroll`, `paper_positions` | Supabase | `pe-service` |
| Live accounts, their modes and sealed credentials | Supabase | the website; `pe-service` sets the effective mode |
| Live orders and money of all accounts: the live journal | trading server | `pe-service` |
| `status.json` | trading server | `pe-service`; a snapshot for people and checks, not a record |

The logs are append-only files of compressed records, each holding the hash of the one before it
(`platform/event-log`). Old source records that nothing needs are removed after a while; a proof of them stays.
Recovery needs the logs, `paper_state.db` and the tables in Supabase together: never delete one of them because
the others exist.

## What `pe-service` does at start

It refuses to start rather than run on doubtful state (`strategies/copy-trade/crates/service/src/main.rs`, `run`):

1. reads its settings and verifies the paper log, which says which financial era it is in;
2. walks the source event log, or continues from a checkpoint and checks the older part later;
3. fetches `service_config` and requires a complete, valid set;
4. opens `paper_state.db`, restores the followed wallets and completes interrupted changes of money;
5. starts its tasks and its web server, and finishes interrupted decisions before new trades come in.

`SIGINT` stops it in order: no new work, then decisions, then storage, within a fixed time
(`strategies/copy-trade/crates/service/src/supervisor.rs`).

## Crates

All root-workspace package names start with `pe-`; folders are grouped by layer (`platform/`, `venues/`,
`strategies/`). The standalone replay engine `pm-replay` lives in its own separate Cargo workspace under
`research/engine/`.

| Layer / Folder | Crate | What it does |
|---|---|---|
| `platform/core-types` | `pe-core-types` | money, prices, quantities, market and wallet identifiers, shared by all others |
| `platform/event-log` | `pe-event-log` | the append-only, hash-chained log files, their checks, retention and checkpoints |
| `platform/source-core` | `pe-source-core` | the contract for a data source |
| `platform/venue-core` | `pe-venue-core` | order and fill types shared across venue adapters |
| `platform/kelly-sizer`, `platform/risk-engine` | `pe-kelly-sizer`, `pe-risk-engine` | position size; allowed or blocked. Pure functions |
| `platform/resolver-card` | `pe-resolver-card` | evidence for how and when a market settles |
| `venues/polymarket-intl/source` | `pe-source-polymarket-public` | Polymarket International's public activity, positions, markets and results |
| `venues/polymarket-intl/venue` | `pe-venue-polymarket` | Polymarket International order book planning, fees, signed orders, receipts and redemption |
| `strategies/copy-trade/crates/trader-index`, `position-ledger` | `pe-trader-index`, `pe-position-ledger` | rebuild a wallet's positions and closed trades from its activity |
| `strategies/copy-trade/crates/copy-signal-engine` | `pe-copy-signal-engine` | does this trade open a position, add to it, reduce it, or is it unclear |
| `strategies/copy-trade/crates/strategy-winner-follow` | `pe-strategy-winner-follow` | combines signal, size and risk into an order intent with its unique key |
| `strategies/copy-trade/crates/execution-core` | `pe-execution-core` | live orders: two-phase submission, journal, reconciliation, redemption |
| `strategies/copy-trade/crates/paper-state`, `paper-pnl` | `pe-paper-state`, `pe-paper-pnl` | the copy-trade service's SQLite state; paper settlement and valuation |
| `strategies/copy-trade/crates/bootstrap` | `pe-bootstrap` | the `pe-bootstrap` program: finding wallets, collecting activity, building and certifying the cache |
| `strategies/copy-trade/crates/service` | `pe-service` | the `pe-service` program: connects all of the above |

## Rules for dependencies

`platform/` never depends on `venues/` or `strategies/`, `venues/<venue>/` never depends on `strategies/` or
another venue, strategies never depend on each other, and nothing in production depends on `research/` or
any non-workspace local path outside `third_party/`. `source-*` never depends on `venue-*`, and `venue-*`
never on a strategy. `risk-engine`, `kelly-sizer`, `copy-signal-engine` and `position-ledger` do no input or
output and read no clock. Strategies emit order intents and an execution layer submits orders; for copy
trading, `strategies/copy-trade/crates/execution-core` fills that role through
`strategies/copy-trade/crates/service/src/live_venue_adapter.rs` or, for the canary,
`strategies/copy-trade/crates/service/src/live_canary.rs`. `bootstrap` and `service` do not depend on each
other; they meet in Supabase.

`third_party/polymarket_client_sdk_v2` is Polymarket's order-signing library with a few reviewed changes.
`scripts/check_polymarket_sdk_vendor.sh` compares it with the original; it runs with the Rust lint checks.

## Tests that need more than Cargo

`.venv-analysis/bin/python scripts/run_ci_suites.py local` runs every check your change can affect (using
the Python environment that [README.md](../README.md) sets up). Besides root-workspace Rust tests and the
standalone `cargo test --locked --manifest-path research/engine/Cargo.toml` suite, there are Python contract
and ranking suites, Postgres suites in a throwaway container, and two shell suites for the activation and
reset scripts. Some Rust tests need that Python environment too, and the full git history.
