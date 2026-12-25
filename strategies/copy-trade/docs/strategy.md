# The strategy

We look for Polymarket wallets whose first buys in 15-minute markets would have made money for someone who
copied them a moment later. We copy those first buys and hold each one until its market settles.
This page says whom we follow, what we copy, how much, and what stops us.
[The system map](../../../docs/architecture.md) shows which program does each step.

## Whom we follow

A wallet has to pass a simulation of copying it. The ranking (`strategies/copy-trade/ranking/latency_shift_rerank.py`, with the
settings at the top of `strategies/copy-trade/ranking/rank_and_push.sh`) does this for every known wallet with enough first buys:

1. **Its first buys.** Only the wallet's first buy in each market counts, over the last 180 days, in the
   15-minute market series in scope (`strategies/copy-trade/crates/bootstrap/src/market_scope.rs`). Test series are out.
2. **Our price, not its price.** Each buy gets the price that others paid a moment later: the highest that a
   first buy of the same outcome paid as a taker, in the first second that has one, from two seconds
   (`LATENCY_SHIFT_SECS`) to two minutes (`FILL_WINDOW_SECS`) after the wallet's buy, plus half a cent.
   Without one, the buy counts as one we would have missed.
3. **The same limits as the service.** The price must be at least 0.15 and below 0.65 before fees, and the end
   of the market's day (midnight UTC) at least one minute and less than 24 hours away.
4. **The return after fees.** The payout divided by the new price with the fee of that moment, minus one.
   Recent buys count more: a buy loses half its weight every 30 days.

A wallet **survives** when all of this holds:

| Test | Limit | Setting |
|---|---|---|
| Enough repriced buys | 20 | `MIN_TRL` |
| On enough different days | 10 | `MIN_ACTIVE_DAYS` |
| Mostly takes offers instead of making them | less than 50% of its first buys as maker | `MAKER_SHARE_CAP` |
| Made money on average, after weights and fees | above zero | |
| Not by luck: the t-statistic of its returns, all buys of a day taken as one group | 3 | `FLOOR_TSTAT` |

Before it ranks, the loop checks that no wallet and no trade that Polymarket reports is missing. It would rather
publish nothing.
Wallets marked as infrastructure (exchanges, bots that serve others) are excluded for good, even if the mark
was a mistake.

A batch lists the survivors that traded in the 72 hours before it was prepared, and fills up with other active
wallets for comparison.
`pe-service` follows every survivor of the newest batch when `active_watchlist_size` is 0, or that many of
them. It starts with a wallet once its history and open positions are proven complete. It stops when the
wallet is no longer a survivor (`watchlist_membership_mode = "full_rerank"`), or earlier, when our own paper
copies of it lost money recently and enough of them have settled to show that they lose overall
(`strategies/copy-trade/crates/service/src/demotion_stat.rs`).

## What we copy

A followed wallet's trade is copied only if every line holds. A refusal is recorded with its reason.

| Condition | Where it is set |
|---|---|
| It is a buy, and the wallet's first buy ever in this market. The attempt uses up that first buy, even if a later check refuses it | `strategies/copy-trade/crates/service/src/entry_gate.rs` |
| With the websocket readers on, the trade is young enough, counted from its own time until the paper copy is prepared or the live order is sent | `copy_latency_budget_secs` |
| Polymarket's own data confirm the market, its two outcomes, the token and that it accepts orders | `strategies/copy-trade/crates/service/src/live_venue_adapter.rs` |
| The market repeats every 15 minutes and is not a test series | `strategies/copy-trade/crates/service/src/orchestrator.rs` |
| The end of the market's day is neither too near nor too far | `min_resolution_horizon_secs`, `max_resolution_horizon_secs` |
| If it buys YES: we hold no unsettled paper YES in a sibling market of which only one can win | `strategies/copy-trade/crates/service/src/orchestrator.rs` |
| The order book is fresh, and its price lies in our range and close to the best offer | `min_fill_price`, `max_fill_price`, `price_impact_cap_bps` |
| Size, money and risk allow at least the venue's smallest order | below |

Several followed wallets may lead us into the same market; each first buy is its own copy. We may pay more
than the wallet did, as long as the price is in range. We never copy its sells.

## How much

`sizing_mode` in `service_config` chooses (`strategies/copy-trade/crates/strategy-winner-follow/src/config.rs`):

| Mode | Size of a copy |
|---|---|
| `cash_fraction:<f>` | the fraction `f` of the cash we have, but never so much that cash falls below 70% of the starting bankroll |
| `dollar` | a fixed amount, `sizing_dollar_usd` |
| `contract` | at least a fixed number of shares, `sizing_contracts`; refused if not available in full |
| `kelly` | a fraction of the Kelly bet, from the wallet's hit rate, our full cost and `slippage_rate`: a tenth on paper, a quarter live. `kelly_fraction_override` changes it; above a tenth that needs an approval setting, above one half it is refused |

The amount covers price and fee. When the book is thin, a paper copy in the first two modes gets smaller, while
a live order is refused. `per_trade_cap` limits a single copy to a share of the available money and of the
starting bankroll; `unlimited` means 100%. A live account can have its own mode and amount.

## What stops us

- **Total loss.** When the paper account or any live account has lost 30% of its starting bankroll
  (`KILL_ONLY_DRAWDOWN_BPS`, `platform/risk-engine/src/lib.rs`), all of them stop buying. Only the owner can
  release this, by putting the hash of the halt's record into `risk_halt_release_hash`.
- **Doubt.** Missing, old or contradictory evidence about a market, a wallet's history or our money means no
  trade. Invalid new shared settings are ignored; the last valid ones stay in force. An account whose own size is
  invalid copies nothing.
- **No other limit.** Limits per wallet, market or group exist in the risk code but are switched off for
  paper and live by the owner's decision.

## Paper and live

Both start from the same signal, the same checks of the wallet and the market, and the same look at the order book.
If that finds no usable price or size, nobody copies. After that the paper account and every armed account accept or
decline the copy by themselves, each with its own money and size. One can copy what another declines: with `cash_fraction`,
too little paper cash does not keep a live account from buying.

The shared setting `mode` is `paper`, or `shadow`, which copies nothing on paper. It does not switch live
trading off. An account trades live when the owner has requested `live_tiny` for it, the service has made that
effective, and its sealed credentials are readable. Live buys are immediate: filled completely at our limit or
better, or cancelled.

A paper copy is priced from the real order book at that moment, with the fee from the venue's schedule. It
cannot show how our own order would have moved the market.

## Settlement

We hold until Polymarket publishes the outcome. A winning share pays one dollar, a split outcome half. The
service requires explicit evidence of the payout; a market that is merely closed is not settled. On paper the
payout is credited once. Live, the profit counts from the settlement on; the money can be used again after the
shares are redeemed on chain.

## How we judge it

The owner decides about going live from the daily paper reports (2026-10-30). The program can also write a
sealed measurement of a period: growth, drawdown, delay and completeness, recomputed from the complete logs and
the database (`pe-service --qualify`, `strategies/copy-trade/crates/service/src/qualification.rs`). Passing it changes no setting.

Rankings of the past flatter the past: wallets that were removed cannot be put back into an old ranking.
Judge a rule on days after it was chosen.

## Decisions by the owner that shape this

- Copy 15-minute markets only. Add no other length (2026-11-13).
- Publish no ranking that misses a wallet or a trade for any reason (2026-10-30).
- Keep every wallet once marked as infrastructure excluded (2026-10-31).
- The ranking and the service must use the same rules (2026-10-05).
- No limits on concentration; the total-loss stop is the only halt.

## Not done, on purpose

- Following a wallet out of a position, hedging, or selling before settlement.
- Guessing which wallets belong to the same person.
- Using another site's scores or rankings as a reason to trade.
- Kalshi. Its public trades do not say who traded, so there is nobody to follow.
