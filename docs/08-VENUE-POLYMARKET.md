# 08 — Venue Playbook: Polymarket

> See [`_BASELINE.md`](_BASELINE.md) for the Rust-only implementation rule and common acceptance gate.
> See [`_GLOSSARY.md`](_GLOSSARY.md) for type aliases, idempotency-key definition (`observed_at_bucket`), and Polymarket rate-limit defaults.

## Objective

Implement Polymarket as a dedicated Rust venue adapter with CLOB data, signed orders, market/user/sports/RTDS sockets, market/event hierarchy, fees/rebates, and rule-specific resolution sources.

## Crate

`venue-polymarket`

Responsibilities:

- Gamma/Data/CLOB API client;
- market WebSocket;
- user WebSocket;
- sports WebSocket;
- (RTDS attributed-trade ingestion is a SOURCE concern, not a venue one: `source-polymarket-public::activity_ws` owns it — #530. The venue adapter keeps market/user/sports sockets and order paths only.)
- signed order submission;
- market and event discovery;
- book snapshots/deltas;
- sports metadata and resolution URLs;
- cost model;
- account/order reconciliation;
- restart/maintenance awareness;
- public proxy-wallet, signature/funder, bridge/deposit, and pUSD collateral documentation tracking for on-chain identity research.

## Types

Authoritative in `core-types`; illustrative subset:

```rust
pub struct PolymarketConditionId(pub String);
pub struct PolymarketTokenId(pub String);
pub struct PolymarketAssetId(pub String);
pub struct PolymarketOrderId(pub String);
pub struct PolymarketPrice(pub Decimal);
pub enum PolymarketOrderType { Gtc, Gtd, Fok, Fak }
```

## Signing and auth

The signing module is isolated. Golden tests, no secret logging, explicit L1/L2 authentication boundaries, and payload hashes. Strategies never call signing functions directly.

Polymarket uses signature types and a funder address that can be an EOA, proxy wallet, or Gnosis Safe. Public profile/trade data exposes `proxyWallet`; an account's active-wallet activity history merges every wallet the account owns, row by row ([contract](15-SOURCES.md), #926); authenticated trading uses the configured funder. The venue adapter keeps these concepts typed and never assumes the displayed wallet is the same thing as the original funding EOA.

### Ordinary live BUY FOKs

Routing comes from the [recorded market protocol](_GLOSSARY.md#polymarket-live-buy-routes).
Admission checks the Gamma condition and ordered outcomes against long and compact CLOB metadata.
It corroborates any supplied long, compact, or book version and binds the selected trading ID to
the book and prepared order. The admitted exchange supplies the EIP-712 verifying contract, pUSD
spender, and fill emitter. A verified websocket frame binds the condition, outcome and side.
For Protocol V2, strict replay binds the trading ID independently from retained Gamma and CLOB
receipts. Shared intake and paper admission use the compatibility alias.

The vendored SDK signs and hashes the shared payload in the admitted domain. The service sends
the exact L2-authenticated bytes once, with redirects and retries disabled, and reconciles an
uncertain response by the retained order hash. Fresh dispatch, recovery, and replay verify the
prepared order against admission. A finalized fill credits only with the full signed principal,
at least the signed quantity, and a fee within reserve. See the
[fee bound](_GLOSSARY.md#polymarket-live-buy-routes). For Router redemption, the service
collects Polygon proof using the remaining monotonic Relayer attempt budget. Strict replay
checks the signed deadline and evidence order under the
[settlement and custody rules](19-WINNER-FOLLOW-STRATEGY.md#live-settlement-and-custody).

### Isolated V2 canary boundary

The dedicated, initially inactive `pe-service-live-canary` remains a separate standard-CTF-exchange
role with independent artifact authorization. It pins SDK 0.7.0 with the
`clob` feature only, the explicit production CLOB host, the standard CTF exchange, `POLY_1271`,
and a deposit-wallet maker/signer/funder. It submits collateral-sized BUY FOKs with an explicit
price limit, zero builder and metadata, and `deferExec = false`. The raw one-shot send returns
the exact response for reconciliation.

Admission requires strict agreement among Gamma canonical tag identity and direct market-tag
evidence, CLOB long/short metadata, the fresh book, resolver card, authenticated account reads,
standard-exchange contract identity, same-egress API jurisdiction evidence, and exact signed fields.
The raw geoblock country must exactly match the authority-bound uppercase ISO country code in the
boot config. A raw `blocked: true` for IE, JP, MT, or NL means close-only on the frontend and does
not block API orders; any other blocked country remains API-blocked. Missing, malformed, mismatched,
or unknown response shapes fail closed, and the authenticated `closed_only` check remains an
independent admission gate. The Gamma market query explicitly requests documented direct tags;
missing or mismatched Geopolitics ID/slug evidence fails closed. The supported market subset is
fee-free, zero-delay, non-Neg-Risk, binary Geopolitics. Current jurisdiction, Gamma tag-shape, and
CLOB `nr`/`fd`/`itode` observations and verification dates are recorded in
[`15-SOURCES.md`](15-SOURCES.md); operations are in
[`36-POLYMARKET-V2-CANARY-RUNBOOK.md`](36-POLYMARKET-V2-CANARY-RUNBOOK.md).

## Sports

Sports markets require resolver cards (sub-types in `_GLOSSARY.md`) with game ID, league, start time, official resolution URL if available, auto-cancel behavior, live-state source, and finality rule.

## Crypto

If market rules specify Chainlink stream data, the model is a Chainlink resolver-shadow model, not a generic BTC model. Pair Chainlink shadow with exchange microstructure, Polymarket book state, RTDS where useful, and latency analysis.

## Cost model

```rust
pub struct PolymarketCostModel {
    pub taker_fee_bps: i32,
    pub maker_rebate_bps: i32,
    pub expected_reward_bps: i32,
    pub chain_or_transfer_cost: Decimal,
}
```

Trade net edge, not gross edge.

## Winner-Follow implications for Polymarket

For pe-service Data API requests, cursor completeness, recording and replay, use the
[canonical v2 contract](_GLOSSARY.md#data-api-v2-contract-pe-service-phase-1); source verification
and retirement provenance live in [`15-SOURCES.md`](15-SOURCES.md#data-api-v2-retirement-and-contract-phase-1).
Market admission's tick rule and the order tick taken from the walked `/book` are canonical in the
[glossary](_GLOSSARY.md#market-admission-tick).

Polymarket is the primary Winner-Follow venue because its public data surfaces support trader-centric reconstruction:

- leaderboard rankings;
- public trades filtered by user/profile address;
- public current and closed positions;
- wallet-attributed Data API v2 activity (see the [verified ascending collection lookup](15-SOURCES.md#forge-forward-activity-window-lookup-747)
  and [fills listed twice](15-SOURCES.md#activity-listing-a-transactions-fills-twice-747));
- market data/orderbook websockets for watched markets;
- transaction hashes for timing verification.

The December 7 RTDS probe observed older-format attributed trades and no confirmed
Protocol V2 trades across seven tested subscriptions. The public CLOB prints in the
capture carried transaction hashes and omitted account attribution. The service uses the
public wallet activity feed for its authenticated-receipt REST backstop. Discovery
provenance and reference dates are recorded in [sources](15-SOURCES.md#polymarket).

The ranker collects platform fee evidence from the Gamma keyset pages it already uses
for scope. It uses the [match-time schedule](_GLOSSARY.md#ranker-fee-rate) for post-cut fee
labels and repricing. Gamma has rewritten fee metadata on closed markets, so the ranker uses its
historical rate before the recorded transition.

The Rust adapter implements:

1. `LeaderboardSnapshot` ingestion across categories and pagination;
2. `TraderTradeEvent` ingestion by watched user;
3. `TraderPositionLedger` reconstruction from trades, activity, and positions;
4. proxy-wallet/funder fields as typed optional public Polymarket metadata;
5. `LeaderSignal` generation for entry/add/trim/exit/flip (definitions in `19-WINNER-FOLLOW-STRATEGY.md`);
6. market websocket subscription management for every watched leader's active markets;
7. copy-order idempotency keyed exactly as in `_GLOSSARY.md` ("Idempotency"): `(leader, source_trade_id, market, outcome, side, observed_at_bucket)` where `observed_at_bucket = floor(observed_at_ms / 1_000)`.

Do not rely on UI scraping. Use official APIs first, then documented public chain data for timing validation where needed.

The venue adapter supplies typed public Polymarket fields and transaction references only; the wallet→operator funding/collateral identity layer was removed in #326.
