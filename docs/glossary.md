# Words we use

Settings and their defaults are not listed here. They live in the code, each with its reason beside it:
`strategies/copy-trade/crates/service/src/config.rs`,
`strategies/copy-trade/crates/service/src/runtime_config.rs`,
`strategies/copy-trade/crates/bootstrap/src/config.rs` and
the top of `strategies/copy-trade/ranking/rank_and_push.sh`.

## Wallets

- **Wallet**: one Polymarket address. The unit we rank and follow; it says nothing about who owns it.
- **Candidate**: a wallet the ranking evaluates.
- **Survivor**: a candidate that passed every test of a ranking.
- **Leader**, or followed wallet: a survivor `pe-service` follows now. The **watchlist** is all of them.
- **Infrastructure wallet**: an exchange or a bot that serves others. Excluded for good.
- **Tombstone**: the record that a wallet was removed from the cache on purpose, and why. An
  infrastructure tombstone is never lifted; others can be.
- **Fence**: a wallet whose history is in doubt. It is not copied. Some fences clear after a later complete
  reading; others stay.

## Markets

- **Market**, or condition: one question with two outcomes. Each outcome has a **token** that can be bought.
- **Series**: markets that repeat, for example every 15 minutes. **Recurrence** is that interval.
- **Neg-risk group**: sibling markets of which only one can end in YES.
- **V1 and V2 markets**: two versions of Polymarket's contracts. They differ in token numbers and in which
  exchange an order is signed for.
- **Data API, Gamma, CLOB**: Polymarket's services for wallet activity, for market descriptions, and for the
  order book and orders. See [outside services](sources.md).
- **Settled**: the payout is known from explicit evidence. **Closed** only means that trading stopped.

## Money

- **Starting bankroll**: the money a paper account or live account starts with; losses are measured against it.
  **Cash** is what is not invested; for paper it is stored in `paper_bankroll.bankroll_str`.
- **Principal**: price times shares. **Fee** comes on top.
- **Basis point (bps)**: a hundredth of a percent. **Atomic**: a millionth of a dollar or share, the smallest
  unit on chain.
- **pUSD**: the dollar token Polymarket settles in.
- **Slippage**: an extra cost we assume when we size a copy by Kelly. How far above the best offer we may buy is
  the **price impact cap**.
- **Maker, taker**: who made an offer, and who accepted one.

## Ranking

- **Cycle**: one complete ranking by `strategies/copy-trade/ranking/rank_and_push.sh`, its retries included. **Batch**: the numbered
  ranking a cycle publishes.
- **Cache**: the SQLite file with every wallet's activity. A cycle works on a **candidate cache**, a copy that
  replaces the installed one only after it is certified.
- **Certified**: checked for completeness, with checksums recorded in a manifest.
- **Classifier**: the version of the rules that turn activity into first buys. Caches record which one made
  them.
- **Latency shift**: the seconds the ranking waits before it prices our copy of a trade.
- **Half-life**: the days after which a result counts half as much.

## The service

- **Entry**: a buy that opens a position in an outcome from zero. A buy that increases one is an **addition**. We
  copy an entry only if it is also the wallet's first buy in the market.
- **Activity group**: all pieces of one transaction by one wallet on one side of one outcome, counted as one
  trade.
- **Frame**: a message from the websocket; it can hold several trades. **Page**: a reading of the Data API.
- **Bracket**: reading a wallet's activity and its positions in turn, three times and twice, to prove that
  nothing happened in between. An **anchor** is the position proven that way.
- **Obligation**: a reading the service still owes a wallet because it saw something incomplete.
- **Decision continuation**: a decision that was written down before it finished, with the version of the rules
  it started under. A restart completes it under those rules.
- **Dispatch seed**: the record that a decision has to be sent to live accounts.
- **Prepared, final**: the two paper-log records around every paper change of money. On restart, an
  unmatched prepared record is retried and blocks recovery if it cannot complete. Live orders use a separate
  live-journal lifecycle.
- **Generation**: one set of logs and state files. **Financial era**: the part of a generation since the last
  paper P&L reset. **Start** is the record that opens an era. A **seal** ends the measurement of a generation.
- **Checkpoint**: recorded progress through the source event log, so that a restart need not read it all first.
- **Fail closed**: when in doubt, do not trade.

## Live trading

- **Requested mode, effective mode**: what the owner asked for on an account, and what the service has put into
  effect. An account trades only when both say `live_tiny`.
- **Sealed credentials**: an account's keys, encrypted so that only the service can open them.
- **Fill or kill (FOK)**: an order that is filled completely at once or not at all.
- **Redemption**: exchanging settled shares for their payout on chain (including split payouts). The **Relayer** is Polymarket's service that
  sends that transaction.
- **Canary**: [a separate, switched-off program](../strategies/copy-trade/docs/canary-runbook.md) that tests live orders.

## Offline research (`research/`)

- **`dev_train` / `private_exam` / `sealed_holdout`**: the three non-overlapping evaluation splits defined in
  `research/harness/configs/datasets.json`. Stage-1 workers consume host-staged, verified `dev_train`
  batches (inside `sandbox.sh` with configured OOS/holdout date patterns masked); the lead runs
  `private_exam` on locked packs; `sealed_holdout` is a single-use veto.
- **Strategy pack**: a self-contained folder under `research/packs/<pack>/` holding `HYPOTHESIS.md`,
  `strategy.py`, `RESULT.md`, and—only on Stage-1 pass—`REGISTRATION.md` locked by `REGISTRATION.sha256`.
- **`execution_physics.v1`**: closed-key, outcome-stripped execution telemetry schema validated by
  `pm_harness.firewall.validate_execution_physics` (fees, latency, slippage, never PnL or win rates).
- **Equivalence Certificate**: lead-verified cross-venue contract equivalence record (checked structurally by
  `pm_harness.venue_physics.validate_equivalence_certificate`) required before cross-venue basis arbitrage.
- **`pm-replay`**: standalone Rust binary in `research/engine/` that replays packed binary-book frames with
  exact integer fee arithmetic.
