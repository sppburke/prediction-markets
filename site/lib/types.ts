import type { Numeric } from "./format";

// One row of the Supabase `wallet_live_stats` view (strategies/copy-trade/db/supabase_schema.sql).
// NUMERIC columns arrive from supabase-js as strings; counts as numbers. Both are
// modelled as `Numeric` and rendered through lib/format.ts.
export interface WalletLiveStats {
  wallet: string;
  // ── watched (paper) side; legacy DB field prefix stays `live_` ──
  live_total_fills: Numeric;
  live_settled_count: Numeric;
  live_open_fills: Numeric;
  live_wins: Numeric;
  live_win_rate: Numeric; // fraction 0..1, null until any settled
  live_realized_pnl: Numeric; // USD
  live_edge: Numeric; // USD per settled trade, null until any settled
  // ── historical (ranker) side, from the current latest_ranking batch ──
  rank: Numeric; // null if aged out of the current batch
  ls_edge: Numeric;
  ls_tstat: Numeric;
  fill_rate: Numeric; // Repricing coverage 0..1, excluding price-band drops from the denominator. Wire name retained.
  n_trades: Numeric; // repriced positions in the eval window
  hit_rate: Numeric; // fraction 0..1 — outcome rate among repriced positions (no win_rate_bps column)
  avg_price: Numeric; // mid price 0..1
  last_trade_unix: Numeric; // Epoch seconds of the last on-chain trade at rank publication. Null for aged-out wallets or batches predating this field.
}

// The singleton `service_runtime` row holds the paper watchlist count and projection token.
// The service publishes both atomically with membership. The ranking alone cannot establish
// the watched set. The schema seeds a zero count before the first publication.
export interface ServiceRuntime {
  watchlist_size: Numeric;
  updated_at: string;
}

// Each `service_config` row's `value_type` drives the admin panel's typed input.
export type ConfigValueType = "bool" | "integer" | "decimal" | "text";
export interface ServiceConfigRow {
  key: string;
  value: string;
  value_type: ConfigValueType;
  description: string | null;
  updated_by: string | null;
  updated_at: string;
}

interface FillBase {
  idempotency_key: string;
  leader_wallet: string;
  source_trade_id: string | null;
  market_id: string;
  outcome_id: number;
  side: string; // 'buy' | 'sell'
  contracts: Numeric;
  fill_price: Numeric;
  entry_unix: number | null;
  event_seq: number;
  inserted_at: string;
}

// Paper-fill detail from the anon-readable `paper_fills` table. Legacy rows can lack a Prepared sequence.
export interface PaperFill extends FillBase {
  principal: Numeric;
  fee: Numeric;
  prepared_seq: number;
}

// An unsettled paper fill: what the overview's unrealized P&L needs (wallet, mark key, `fillPnl` inputs).
export type OpenFill = Pick<
  PaperFill,
  "leader_wallet" | "market_id" | "outcome_id" | "side" | "contracts" | "fill_price" | "principal" | "fee"
>;

// Display-safe account control state. Credential ciphertext is intentionally absent.
export interface AccountAdminRow {
  account_id: string;
  is_primary: boolean;
  login_email: string | null;
  enabled: boolean;
  execution_order: number;
  requested_live_mode: "off" | "live_tiny";
  effective_live_mode: "off" | "live_tiny";
  live_sizing_mode: "kelly" | "dollar" | "contract" | null;
  live_sizing_dollar_usd: Numeric;
  live_sizing_contracts: Numeric;
  created_at: string;
  updated_at: string;
  credentials: AccountCredentialMetadata | null;
}

export interface AccountCredentialMetadata {
  bundle_version: number;
  key_id: string;
  fingerprint: string;
  updated_at: string;
}

export interface LiveFill extends FillBase {
  account_id: string;
}

export interface LivePosition {
  account_id: string;
  market_id: string;
  outcome_id: number;
  long_contracts: Numeric;
  short_contracts: Numeric;
  cost_basis: Numeric;
}

export interface LiveAccountState {
  account_id: string;
  free_collateral: Numeric;
  reserved: Numeric;
  unredeemed_value: Numeric;
  last_reconciled_at: string | null;
  admission_closed_reason: string | null;
}
