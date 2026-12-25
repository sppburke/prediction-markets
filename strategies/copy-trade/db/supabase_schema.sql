-- Supabase schema for the copy-trade wallet-ranking handoff.
-- LOCAL ranker writes append-only batches (heavy compute, has the 359 GB wallet DB);
-- VPS reads the latest batch (light) and runs the absolute-loss demotion test.
-- `batch_id` is the EPOCH — append-only history future-proofs the "is a wholesale
-- top-N swap at frequency X worthwhile" replay (project_copytrade_knockout_policy).
-- Idempotent: safe to re-run.

create table if not exists ranking_batches (
  batch_id           bigserial primary key,   -- the epoch
  created_at         timestamptz not null default now(),
  git_sha            text,
  config_hash        text,
  band_lo            numeric,                 -- entry-price band [lo, hi]
  band_hi            numeric,
  ttr_floor_secs     integer,                 -- min time-to-resolution (copyability floor)
  ttr_max_secs       integer,                 -- max TTR (72h)
  latency_shift_secs integer,                 -- Δ used for the latency-shifted fill
  universe_size      integer,
  notes              text
);
-- Content-addressed publication identity. Nullable keeps every pre-RPC/direct-insert
-- historical batch compatible; new production pushes set it through
-- `publish_ranking_batch`, whose unique index makes an ambiguous HTTP retry converge.
alter table ranking_batches add column if not exists publish_key text;
create unique index if not exists idx_ranking_batches_publish_key
  on ranking_batches (publish_key) where publish_key is not null;

create table if not exists ranking_entries (
  batch_id    bigint  not null references ranking_batches(batch_id) on delete cascade,
  rank        integer not null,               -- 1..N (top-200 bench; live width is runtime config)
  wallet_hex  text    not null,
  ls_edge     numeric,                         -- latency-shifted mean net return
  ls_tstat    numeric,                         -- latency-shifted net t-stat
  fill_rate   numeric,                         -- repricing coverage: fraction of positions repriced
                                               -- at the minute reference (#536; name kept for wire compat)
  n_trades    integer,                         -- repriced positions in the eval window
  hit_rate    numeric,                         -- outcome rate among repriced positions (Kelly p input)
  avg_price   numeric,
  primary key (batch_id, rank)
);
create index if not exists idx_ranking_entries_wallet on ranking_entries (wallet_hex);
-- Real last-trade clock (#357): push-time snapshot of MAX(timestamp_unix) per wallet.
-- Nullable + idempotent so an existing project gains the column with no rebuild; the VPS
-- seeds each admitted wallet's poll cursor (the inactivity clock) from this value.
alter table ranking_entries add column if not exists last_trade_unix bigint;
-- Ranker eligibility verdict (#518): the pass-2 ranker's own pass/fail for this wallet. The
-- published batch is a 200-row BENCH — survivors first, then rows that failed the gate — and
-- pe-service admits ONLY `true` rows to the live watchlist. Nullable + idempotent for the same
-- reason as the column above; NULL means "no verdict recorded" (a pre-#518 batch or a legacy
-- replayed publication) and is NOT admitted, because missing evidence never confers eligibility.
alter table ranking_entries add column if not exists survives boolean;
alter table ranking_batches add column if not exists classifier_version integer;
alter table ranking_entries add column if not exists history_through_unix bigint;

create table if not exists ranking_scope_drops (
  batch_id        bigint not null references ranking_batches(batch_id) on delete cascade,
  wallet_hex      text not null,
  scope_kind      text not null check (scope_kind in ('market', 'event')),
  scope_id        text not null,
  dropped_at_unix bigint not null,
  cause           text not null check (cause in (
    'conversion', 'order_dependent', 'overflow', 'underflow',
    'unknown_condition', 'unknown_type', 'unmapped', 'unrepresentable')),
  primary key (batch_id, wallet_hex, scope_kind, scope_id)
);

-- #822: extend existing installations as well as the fresh-table definition above.
alter table ranking_scope_drops
  drop constraint if exists ranking_scope_drops_cause_check;
alter table ranking_scope_drops
  add constraint ranking_scope_drops_cause_check
  check (cause in (
    'conversion', 'order_dependent', 'overflow', 'underflow',
    'unknown_condition', 'unknown_type', 'unmapped', 'unrepresentable'));

-- Spans outlive pruned batches; their endpoints intentionally have no batch FK.
create table if not exists ranking_neg_risk_group_spans (
  group_id      text not null,
  from_batch_id bigint not null,
  to_batch_id   bigint,
  primary key (group_id, from_batch_id),
  check (to_batch_id is null or to_batch_id > from_batch_id)
);
create unique index if not exists idx_ranking_neg_risk_group_spans_open
  on ranking_neg_risk_group_spans (group_id) where to_batch_id is null;
create index if not exists idx_ranking_neg_risk_group_spans_from
  on ranking_neg_risk_group_spans (from_batch_id);
create index if not exists idx_ranking_neg_risk_group_spans_to
  on ranking_neg_risk_group_spans (to_batch_id) where to_batch_id is not null;

-- Atomic, idempotent ranking publication. PostgREST executes each RPC request in one
-- transaction: the new epoch is therefore invisible until all entries exist, and any
-- validation/insert failure rolls the whole request back. A retry with the same SHA-256
-- content key reuses the original batch_id and entry rows.
create or replace function publish_ranking_batch(
  p_publish_key text,
  p_batch       jsonb,
  p_entries     jsonb
) returns bigint
language plpgsql
as $$
declare
  v_batch_id       bigint;
  v_expected       integer;
  v_distinct_ranks integer;
  v_min_rank       integer;
  v_max_rank       integer;
  v_missing_wallet integer;
  v_actual         integer;
begin
  if p_publish_key is null or p_publish_key !~ '^[0-9a-f]{64}$' then
    raise exception 'publish key must be a lowercase SHA-256 hex digest';
  end if;
  if jsonb_typeof(p_batch) is distinct from 'object' then
    raise exception 'batch payload must be a JSON object';
  end if;
  if jsonb_typeof(p_entries) is distinct from 'array' then
    raise exception 'entries payload must be a JSON array';
  end if;

  v_expected := jsonb_array_length(p_entries);
  if v_expected < 1 then
    raise exception 'entries payload must not be empty';
  end if;

  select count(distinct entry.rank), min(entry.rank), max(entry.rank),
         count(*) filter (where entry.wallet_hex is null or entry.wallet_hex = '')
    into v_distinct_ranks, v_min_rank, v_max_rank, v_missing_wallet
    from jsonb_to_recordset(p_entries) as entry(
      rank            integer,
      wallet_hex      text,
      ls_edge         numeric,
      ls_tstat        numeric,
      fill_rate       numeric,
      n_trades        integer,
      hit_rate        numeric,
      avg_price       numeric,
      last_trade_unix bigint,
      survives        boolean
    );
  if v_distinct_ranks <> v_expected or v_min_rank <> 1 or v_max_rank <> v_expected then
    raise exception 'entry ranks must be unique and contiguous from 1';
  end if;
  if v_missing_wallet <> 0 then
    raise exception 'every entry requires wallet_hex';
  end if;

  insert into ranking_batches (
    publish_key, git_sha, config_hash, band_lo, band_hi, ttr_floor_secs,
    ttr_max_secs, latency_shift_secs, universe_size, notes
  )
  values (
    p_publish_key,
    p_batch->>'git_sha',
    p_batch->>'config_hash',
    nullif(p_batch->>'band_lo', '')::numeric,
    nullif(p_batch->>'band_hi', '')::numeric,
    nullif(p_batch->>'ttr_floor_secs', '')::integer,
    nullif(p_batch->>'ttr_max_secs', '')::integer,
    nullif(p_batch->>'latency_shift_secs', '')::integer,
    nullif(p_batch->>'universe_size', '')::integer,
    p_batch->>'notes'
  )
  on conflict (publish_key) where publish_key is not null do update
    set publish_key = excluded.publish_key
  returning batch_id into v_batch_id;

  insert into ranking_entries (
    batch_id, rank, wallet_hex, ls_edge, ls_tstat, fill_rate, n_trades,
    hit_rate, avg_price, last_trade_unix, survives
  )
  select
    v_batch_id, entry.rank, entry.wallet_hex, entry.ls_edge, entry.ls_tstat,
    entry.fill_rate, entry.n_trades, entry.hit_rate, entry.avg_price,
    entry.last_trade_unix, entry.survives
  from jsonb_to_recordset(p_entries) as entry(
    rank            integer,
    wallet_hex      text,
    ls_edge         numeric,
    ls_tstat        numeric,
    fill_rate       numeric,
    n_trades        integer,
    hit_rate        numeric,
    avg_price       numeric,
    last_trade_unix bigint,
    survives        boolean
  )
  on conflict (batch_id, rank) do nothing;

  select count(*) into v_actual
    from ranking_entries
   where batch_id = v_batch_id;
  if v_actual <> v_expected then
    raise exception
      'published batch % has % entries; expected %',
      v_batch_id, v_actual, v_expected;
  end if;

  return v_batch_id;
end;
$$;

revoke all on function publish_ranking_batch(text, jsonb, jsonb)
  from public, anon, authenticated;
grant execute on function publish_ranking_batch(text, jsonb, jsonb)
  to service_role;

create or replace function publish_ranking_batch_v2(
  p_publish_key text,
  p_batch       jsonb,
  p_entries     jsonb,
  p_scope_drops jsonb
) returns bigint
language plpgsql
-- The first publication of a large neg-risk group set outlasts authenticator's 8 s limit; PostgREST hoists this.
set statement_timeout = '120s'
as $$
declare
  v_batch_id bigint;
  v_new_batch boolean;
  v_expected integer;
  v_actual   integer;
begin
  if jsonb_typeof(p_scope_drops) is distinct from 'array' then
    raise exception 'scope drops payload must be a JSON array';
  end if;
  if p_batch->>'classifier_version' is null then
    raise exception 'batch requires classifier_version';
  end if;
  -- Serialize publications before the inherited RPC allocates a batch id.
  perform pg_advisory_xact_lock(823, 1);
  select not exists (select 1 from ranking_batches where publish_key = p_publish_key)
    into v_new_batch;
  v_batch_id := publish_ranking_batch(p_publish_key, p_batch, p_entries);
  update ranking_batches
     set classifier_version = (p_batch->>'classifier_version')::integer
   where batch_id = v_batch_id;

  update ranking_entries stored
     set history_through_unix = entry.history_through_unix
    from jsonb_to_recordset(p_entries) as entry(rank integer, history_through_unix bigint)
   where stored.batch_id = v_batch_id and stored.rank = entry.rank
     and entry.history_through_unix is not null;
  get diagnostics v_actual = row_count;
  if v_actual <> jsonb_array_length(p_entries) then
    raise exception 'every entry requires history_through_unix';
  end if;

  insert into ranking_scope_drops (
    batch_id, wallet_hex, scope_kind, scope_id, dropped_at_unix, cause
  )
  select v_batch_id, dropped.wallet_hex, dropped.scope_kind, dropped.scope_id,
         dropped.dropped_at_unix, dropped.cause
    from jsonb_to_recordset(p_scope_drops) as dropped(
      wallet_hex text, scope_kind text, scope_id text, dropped_at_unix bigint, cause text
    )
   where exists (select 1 from ranking_entries entry
                 where entry.batch_id = v_batch_id and entry.wallet_hex = dropped.wallet_hex)
  on conflict (batch_id, wallet_hex, scope_kind, scope_id) do nothing;
  v_expected := jsonb_array_length(p_scope_drops);
  select count(*) into v_actual from ranking_scope_drops where batch_id = v_batch_id;
  if v_actual <> v_expected then
    raise exception 'published batch % has % scope drops; expected %',
      v_batch_id, v_actual, v_expected;
  end if;

  -- Missing key preserves the set while SQL and publisher installs are staggered.
  if v_new_batch and p_batch ? 'neg_risk_group_ids' then
    if jsonb_typeof(p_batch->'neg_risk_group_ids') is distinct from 'array' then
      raise exception 'neg_risk_group_ids must be a JSON array';
    end if;
    update ranking_neg_risk_group_spans span
       set to_batch_id = v_batch_id
     where span.to_batch_id is null
       and not exists (
         select 1 from jsonb_array_elements_text(p_batch->'neg_risk_group_ids') as listed(group_id)
          where listed.group_id = span.group_id
       );
    insert into ranking_neg_risk_group_spans (group_id, from_batch_id)
    select distinct listed.group_id, v_batch_id
      from jsonb_array_elements_text(p_batch->'neg_risk_group_ids') as listed(group_id)
     where not exists (
       select 1 from ranking_neg_risk_group_spans span
        where span.group_id = listed.group_id and span.to_batch_id is null
     );
  end if;
  return v_batch_id;
end;
$$;

revoke all on function publish_ranking_batch_v2(text, jsonb, jsonb, jsonb)
  from public, anon, authenticated;
grant execute on function publish_ranking_batch_v2(text, jsonb, jsonb, jsonb)
  to service_role;
notify pgrst, 'reload schema';

create table if not exists wallet_lifecycle_events (
  id              bigserial primary key,       -- VPS writes the demotion/promotion audit trail
  ts              timestamptz not null default now(),
  wallet_hex      text not null,
  event           text not null check (event in ('promote','demote')),
  reason          text,                         -- e.g. 'upper_cb_edge<0 & realized_pnl<0'
  live_pnl        numeric,
  trades_observed integer,
  from_batch_id   bigint references ranking_batches(batch_id) on delete set null
);
create index if not exists idx_lifecycle_wallet on wallet_lifecycle_events (wallet_hex, ts);
-- Demote audit records the wallet's real last trade at eviction time (#357); nullable + idempotent.
alter table wallet_lifecycle_events add column if not exists last_trade_unix bigint;
-- #411: keep `from_batch_id` ON DELETE SET NULL so the ranker push can prune old
-- `ranking_batches` (keep newest N) without RESTRICT-blocking on a referencing audit row.
-- It is provenance only (the wallet's admission batch); nulling it on prune preserves the
-- demote/promote audit row while letting the batch be reclaimed. The inline FK above covers
-- fresh DBs; this drop+add (idempotent, mirrors the `drop policy if exists` idiom below)
-- migrates an existing DB. Today every `from_batch_id` is null (the demote writer emits null),
-- so this is a no-op on current data and forward-proofs a future promote writer.
alter table wallet_lifecycle_events
  drop constraint if exists wallet_lifecycle_events_from_batch_id_fkey;
alter table wallet_lifecycle_events
  add constraint wallet_lifecycle_events_from_batch_id_fkey
  foreign key (from_batch_id) references ranking_batches(batch_id) on delete set null;

-- Convenience read for the VPS: the current bench = entries of the most recent batch.
-- `security_invoker = true` (Supabase lint 0010_security_definer_view): the view executes
-- with the *querying* role's privileges, not the owner's, so it cannot bypass RLS. Readers
-- therefore need read access to BOTH base tables it touches (`ranking_entries` and the
-- `ranking_batches` subquery) — see the RLS block below. Service-role readers (secret key)
-- bypass RLS regardless, so pe-service's refresh and the ranker push are unaffected.
create or replace view latest_ranking
  with (security_invoker = true) as
  select e.* from ranking_entries e
  where e.batch_id = (select max(batch_id) from ranking_batches)
  order by e.rank;

-- ════════════════════════════════════════════════════════════════════════════
-- Paper-trade analytics sink (issue #343 PR2).
-- pe-service dual-writes paper fills + settlements here (best-effort; local
-- paper_state.db stays authoritative). The historical-vs-live site (PR3) reads
-- the `wallet_live_stats` view with the anon key, gated by the RLS below.
-- Idempotent: safe to re-run.
-- ════════════════════════════════════════════════════════════════════════════

create table if not exists paper_fills (
  idempotency_key text        primary key,    -- wf|{leader}|{src}|{mkt}|{outcome}|{side}|{bucket}
  leader_wallet   text        not null,        -- parsed from the idempotency key
  source_trade_id text,
  market_id       text        not null,
  outcome_id      integer     not null,
  side            text        not null,        -- 'buy' | 'sell'
  contracts       numeric     not null,
  fill_price      numeric     not null,
  entry_unix      bigint,                       -- leader trade observed_at (from the key)
  event_seq       bigint      not null,         -- event-log frame (sparse; sink HWM cursor)
  inserted_at     timestamptz not null default now()
);

-- Exact economics written by the paper financial protocol (scripts/supabase_paper_state_schema.sql adds
-- the same columns); declared here too so `wallet_live_stats` can use them on a fresh database. Rows
-- written before that protocol keep both null.
alter table paper_fills add column if not exists principal numeric;
alter table paper_fills add column if not exists fee numeric;

create table if not exists settled_markets (
  market_id       text        primary key,
  outcome_prices  jsonb       not null,         -- array of resolved per-outcome prices
  credit_applied  numeric     not null,
  settled_at_unix bigint      not null,
  inserted_at     timestamptz not null default now()
);

-- Liquidity-at-fill capture (issue #350 WS2 PR-H): one row per BUY fill carrying the Gamma
-- depth scalars plus the filled outcome's CLOB ask-side depth. `idempotency_key` mirrors
-- `paper_fills(idempotency_key)` but declares NO foreign key — the relationship is documentary
-- (the canonical SQLite sidecar likewise has no FK; `paper_fills` is append-only). A `/book`
-- failure yields a partial row: `absorbable_usd_100bps`/`ask_levels_json` are null.
create table if not exists fill_market_snapshots (
  idempotency_key       text        primary key,
  liquidity             numeric,                  -- Gamma order-book depth (USD), nullable
  volume                numeric,                  -- Gamma cumulative volume (USD), nullable
  absorbable_usd_100bps numeric,                  -- Σ price·size within 100 bps of best ask
  ask_levels_json       jsonb,                    -- raw ask levels [{price,size}], nullable
  captured_at_unix      bigint      not null,
  inserted_at           timestamptz not null default now()
);

-- Writer-only fill catch-up cursor: the contiguous-prefix `event_seq` confirmed in
-- Supabase. Single row (id = 1). No anon access (see RLS below).
create table if not exists supabase_sink_hwm (
  id             integer     primary key default 1 check (id = 1),
  last_event_seq bigint      not null default -1
);
insert into supabase_sink_hwm (id, last_event_seq) values (1, -1)
  on conflict (id) do nothing;

-- Service runtime telemetry: the size of pe-service's current live watchlist (the wallets
-- it actually copies = the maintained working set capped by `active_watchlist_size`, held by
-- a score-update-only refresh and the maintenance tick — issue #350 WS1). The count lives
-- only in service memory, so the analytics site cannot derive it from latest_ranking plus
-- the configured cap — pe-service publishes it here after bootstrap, refreshes, and runtime
-- capacity changes. Single row
-- (id = 1). Anon-readable (see RLS below).
create table if not exists service_runtime (
  id             integer     primary key default 1 check (id = 1),
  watchlist_size integer     not null default 0,
  updated_at     timestamptz not null default now()
);
insert into service_runtime (id, watchlist_size) values (1, 0)
  on conflict (id) do nothing;

-- ── Operator runtime config (issue #398 WS1) ─────────────────────────────────
-- Supabase is authoritative for all non-secret runtime knobs. pe-service polls this table
-- (WS1, 30 s) into an ArcSwap snapshot and rebuilds the strategy config per event; the admin
-- panel (WS3) edits rows with the service-role key. Secrets, paths, bind, channel caps, and
-- supabase_authoritative stay env/boot-frozen and are NOT here. KV layout (one row per knob)
-- so old binaries ignore unknown keys and new keys land additively. value_type drives the
-- admin panel's typed input (bool | integer | decimal | text).
create table if not exists service_config (
  key        text        primary key,
  value      text        not null,
  value_type text        not null check (value_type in ('bool', 'integer', 'decimal', 'text')),
  description text,
  updated_at timestamptz not null default now(),
  updated_by text                                    -- admin email (WS3 PATCH); null for the seed
);

-- Seed every non-secret knob with its compiled boot default. The sizing keys carry the live
-- smoke-test/service.toml override (sizing_mode=dollar, sizing_dollar_usd=25), so the pre-first-poll
-- window and any Supabase outage size at $25 flat, never Kelly (#398 WS2 cutover safety). `do
-- nothing` never clobbers a live admin edit. Rust tests assert these match the boot defaults: the
-- flat-scalar keys in strategies/copy-trade/crates/service/src/config.rs `service_config_seed_matches_boot_defaults`, and
-- RuntimeConfig-only keys (including the three keys reassembled into SizingMode) in runtime_config
-- `seed_reconstructs_boot_strategy`.
insert into service_config (key, value, value_type, description) values
  ('active_watchlist_size',                 '0',      'integer', 'Maximum top-ranked wallets pe-service actively follows; hot-reloaded every 30 seconds (0 = every survivor, 1..200 caps)'),
  ('mode',                                  'paper',  'text',    'Shared strategy mode: paper | shadow. live_tiny and promoted are rejected here; live trading is set per account'),
  ('max_fill_price',                        '0.65',   'decimal', 'Skip BUYs at or above this current price'),
  ('min_fill_price',                        '0.15',   'decimal', 'Skip BUYs below this current price (run28 band lower bound; 0 disables)'),
  ('min_resolution_horizon_secs',           '60',     'integer', 'Copy only if the UTC midnight ending the day of the order-book end date is at least this many seconds away (0 disables)'),
  ('max_resolution_horizon_secs',           '86400',  'integer', 'Copy only if the UTC midnight ending the day of the order-book end date is less than this many seconds away (0 disables)'),
  ('price_impact_cap_bps',                  '100',    'integer', 'Mandatory price-impact cap: a BUY may take asks up to this many bps above the best ask (1..=10000)'),
  ('flip_human_approved',                   'false',  'bool',    'Approval flag for Flip trades (admin-editable, audit-logged); the copy path admits first entries only, so Flips are not copied'),
  ('kelly_fraction_above_default_human_approved', 'false', 'bool', 'Approval flag: allow a Kelly fraction above the mode default'),
  ('per_trade_cap',                         'mode_default', 'text', 'Per-trade cap on the all-in debit (principal plus fee reserve) as a share of the sizing bankroll: mode_default (25 bps) | unlimited | bps:N (1..=10000)'),
  ('slippage_rate',                         '0.01',   'decimal', 'Expected BUY slippage: sizing multiplies the all-in cost per share (price plus fee) by 1 + this rate (0..=1)'),
  ('sizing_mode',                           'dollar', 'text',    'Shared PAPER sizing mode: kelly | dollar | contract | cash_fraction:f (0 < f < 1: that share of cash per copy, kept above the cash floor). Reaches ordinary-live only as the fallback when accounts.live_sizing_mode is NULL'),
  ('sizing_dollar_usd',                     '25',     'decimal', 'USD per PAPER trade when sizing_mode=dollar. Live accounts size from accounts.live_sizing_dollar_usd; this value reaches live only via the NULL live_sizing_mode fallback'),
  ('sizing_contracts',                      '1',      'integer', 'Contracts per trade when sizing_mode=contract (parked default)')
  on conflict (key) do nothing;

-- Operator watchlist (issue #398): the wallets pe-service copies, written by the service-role
-- key. Anon-readable so the dashboard's Live tab can compute watched-set membership. Distinct
-- from latest_ranking (the full bench); this is the live maintained working set.
create table if not exists service_watchlist (
  wallet_hex text        primary key,
  rank       integer,
  updated_at timestamptz not null default now()
);
-- Additive and old-reader-compatible: legacy readers selecting wallet_hex/rank are unchanged.
alter table service_watchlist
  add column if not exists leader_score_bps integer not null default 0;

-- Sole serialized watchlist projection owner (#544). The service passes its last applied
-- service_runtime.updated_at token; stale writers lose before any delete/insert occurs.
create or replace function service_watchlist_replace_v1(
  expected_token timestamptz,
  entries        jsonb
) returns table(new_token timestamptz, count integer)
language plpgsql
as $$
declare
  v_current_token timestamptz;
  v_new_token     timestamptz;
  v_expected      integer;
  v_distinct_wallets integer;
begin
  if jsonb_typeof(entries) is distinct from 'array' then
    raise exception using errcode = 'P5442',
      message = 'service_watchlist_replace_v1_invalid_entries: entries must be an array';
  end if;

  v_expected := jsonb_array_length(entries);
  if exists (
    select 1
      from jsonb_array_elements(entries) as item(value)
     where jsonb_typeof(value) is distinct from 'object'
        or not (value ?& array['wallet_hex', 'rank', 'leader_score_bps'])
        or jsonb_typeof(value->'wallet_hex') is distinct from 'string'
        or (value->>'wallet_hex') !~ '^0x[0-9a-f]{40}$'
        or case
             when jsonb_typeof(value->'rank') = 'number'
              and (value->>'rank') ~ '^[1-9][0-9]*$'
             then (value->>'rank')::numeric > 2147483647
             else true
           end
        or case
             when jsonb_typeof(value->'leader_score_bps') = 'number'
              and (value->>'leader_score_bps') ~ '^-?[0-9]+$'
             then (value->>'leader_score_bps')::numeric
                    not between -2147483648 and 2147483647
             else true
           end
  ) then
    raise exception using errcode = 'P5442',
      message = 'service_watchlist_replace_v1_invalid_entries: malformed entry';
  end if;

  select count(distinct value->>'wallet_hex')
    into v_distinct_wallets
    from jsonb_array_elements(entries) as item(value);
  if v_distinct_wallets <> v_expected then
    raise exception using errcode = 'P5442',
      message = 'service_watchlist_replace_v1_invalid_entries: duplicate wallet_hex';
  end if;
  select updated_at into v_current_token
    from service_runtime
   where id = 1
   for update;
  if not found or v_current_token is distinct from expected_token then
    raise exception using errcode = 'P5441',
      message = 'service_watchlist_replace_v1_conflict';
  end if;

  -- Supabase preloads safeupdate for the API role, so retain an explicit predicate.
  delete from service_watchlist where true;
  insert into service_watchlist (wallet_hex, rank, leader_score_bps, updated_at)
  select value->>'wallet_hex',
         (value->>'rank')::integer,
         (value->>'leader_score_bps')::integer,
         greatest(clock_timestamp(), v_current_token + interval '1 microsecond')
    from jsonb_array_elements(entries) as item(value);

  v_new_token := greatest(clock_timestamp(), v_current_token + interval '1 microsecond');
  update service_runtime
     set watchlist_size = v_expected,
         updated_at = v_new_token
   where id = 1;

  return query select v_new_token, v_expected;
end;
$$;

revoke all on function service_watchlist_replace_v1(timestamptz, jsonb)
  from public, anon, authenticated;
grant execute on function service_watchlist_replace_v1(timestamptz, jsonb)
  to service_role;
notify pgrst, 'reload schema';

-- Per-wallet historical (ranker) vs live (paper) stats. `security_invoker = true` so the
-- view executes with the *querying* role's privileges and the anon RLS below applies.
-- This file is the view's only definition. Live realized P&L is `pe_paper_pnl::realized_edge`
-- (`strategies/copy-trade/crates/paper-pnl`): for a settled fill with recorded economics, BUY = payout − principal − fee
-- and SELL = principal − payout − fee, where payout = resolved_outcome_price × contracts. A row
-- written before the paper financial protocol (no principal/fee) keeps the notional
-- side_sign × (resolved_outcome_price − fill_price) × contracts. A fill is won iff realized > 0.
-- FULL OUTER join on lower(wallet) so admitted-but-not-yet-traded wallets (ranker only)
-- and aged-out live wallets (fills only, no longer in latest_ranking) both appear.
create or replace view wallet_live_stats
  with (security_invoker = true) as
  with fill_rows as (
    select
      lower(f.leader_wallet)                                          as wallet,
      s.market_id is not null                                         as settled,
      case
        when f.principal is not null and f.fee is not null then
          (case f.side when 'buy' then 1 else -1 end)
            * (coalesce((s.outcome_prices ->> f.outcome_id)::numeric, 0) * f.contracts
               - f.principal)
            - f.fee
        else
          (case f.side when 'buy' then 1 else -1 end)
            * (coalesce((s.outcome_prices ->> f.outcome_id)::numeric, 0) - f.fill_price)
            * f.contracts
      end                                                             as realized
    from paper_fills f
    left join settled_markets s on s.market_id = f.market_id
  ),
  fill_stats as (
    select
      wallet,
      count(*)                                                        as live_total_fills,
      count(*) filter (where settled)                                 as live_settled_count,
      count(*) filter (where not settled)                             as live_open_fills,
      count(*) filter (where settled and realized > 0)                as live_wins,
      coalesce(sum(realized) filter (where settled), 0)               as live_realized_pnl
    from fill_rows
    group by wallet
  )
  select
    coalesce(fs.wallet, lower(r.wallet_hex))                          as wallet,
    -- live (paper) stats
    coalesce(fs.live_total_fills, 0)                                  as live_total_fills,
    coalesce(fs.live_settled_count, 0)                                as live_settled_count,
    coalesce(fs.live_open_fills, 0)                                   as live_open_fills,
    coalesce(fs.live_wins, 0)                                         as live_wins,
    case when coalesce(fs.live_settled_count, 0) > 0
         then fs.live_wins::numeric / fs.live_settled_count end       as live_win_rate,
    coalesce(fs.live_realized_pnl, 0)                                 as live_realized_pnl,
    case when coalesce(fs.live_settled_count, 0) > 0
         then fs.live_realized_pnl / fs.live_settled_count end        as live_edge,
    -- historical (ranker) stats from the current batch
    r.rank, r.ls_edge, r.ls_tstat, r.fill_rate, r.n_trades, r.hit_rate, r.avg_price,
    -- the wallet's real last on-chain trade time (epoch seconds), captured at the
    -- rank push (#357); null for aged-out wallets (fills-only, not in latest_ranking)
    -- or pre-#357 batches that predate the column.
    r.last_trade_unix
  from fill_stats fs
  full outer join latest_ranking r on fs.wallet = lower(r.wallet_hex);

-- ── Row-level security ───────────────────────────────────────────────────────
-- The site reads with the anon/publishable key (subject to RLS); pe-service writes
-- with the service-role secret key (bypasses RLS). Net-new: the schema had no RLS.
-- `drop policy if exists` keeps the create idempotent (Postgres has no
-- `create policy if not exists`).
alter table paper_fills enable row level security;
drop policy if exists "paper_fills_anon_read" on paper_fills;
create policy "paper_fills_anon_read" on paper_fills for select to anon using (true);
grant select on paper_fills to anon;

alter table settled_markets enable row level security;
drop policy if exists "settled_markets_anon_read" on settled_markets;
create policy "settled_markets_anon_read" on settled_markets for select to anon using (true);
grant select on settled_markets to anon;

-- Liquidity-at-fill snapshots (#350 WS2 PR-H): anon read-only, writer (service-role) inserts
-- bypass RLS. No anon write policy → anon insert is rejected (42501), matching paper_fills.
alter table fill_market_snapshots enable row level security;
drop policy if exists "fill_market_snapshots_anon_read" on fill_market_snapshots;
create policy "fill_market_snapshots_anon_read" on fill_market_snapshots for select to anon using (true);
grant select on fill_market_snapshots to anon;

-- The site is the first anon reader of ranking_entries. Because `latest_ranking` and
-- `wallet_live_stats` are both `security_invoker` views (Supabase lint 0010), an anon read of
-- either runs the underlying scans as `anon`, so anon needs an explicit read policy on every
-- base table those views touch. Service-role readers/writers (secret key) bypass RLS, so the
-- ranker push and pe-service refresh are unaffected. No anon write policy is created.
alter table ranking_entries enable row level security;
drop policy if exists "ranking_entries_anon_read" on ranking_entries;
create policy "ranking_entries_anon_read" on ranking_entries for select to anon using (true);
grant select on ranking_entries to anon;

alter table ranking_scope_drops enable row level security;
drop policy if exists "ranking_scope_drops_anon_read" on ranking_scope_drops;
create policy "ranking_scope_drops_anon_read" on ranking_scope_drops for select to anon using (true);
grant select on ranking_scope_drops to anon;

alter table ranking_neg_risk_group_spans enable row level security;
drop policy if exists "ranking_neg_risk_group_spans_anon_read" on ranking_neg_risk_group_spans;
create policy "ranking_neg_risk_group_spans_anon_read" on ranking_neg_risk_group_spans for select to anon using (true);
grant select on ranking_neg_risk_group_spans to anon;

-- `latest_ranking` evaluates `(select max(batch_id) from ranking_batches)`; under
-- security_invoker the anon caller runs that subquery, so anon needs read access here too.
-- RLS on + an anon read policy mirrors the ranking_entries block above (and clears the
-- rls_disabled_in_public lint on this table). The ranker push writes with the service-role
-- key, which bypasses RLS — identical to the ranking_entries precedent.
alter table ranking_batches enable row level security;
drop policy if exists "ranking_batches_anon_read" on ranking_batches;
create policy "ranking_batches_anon_read" on ranking_batches for select to anon using (true);
grant select on ranking_batches to anon;

-- Writer-only cursor: RLS enabled with NO anon policy and NO grant — anon cannot touch it.
alter table supabase_sink_hwm enable row level security;

-- Writer-only audit trail (#350 WS1 PR-D): pe-service appends demote/promote rows with the
-- service-role key (bypasses RLS). RLS enabled with NO anon policy and NO grant — anon cannot
-- touch it, matching the supabase_sink_hwm precedent above.
alter table wallet_lifecycle_events enable row level security;

-- The site reads the live watchlist size for the "N watched" KPI; pe-service writes it with
-- the service-role key (bypasses RLS). Anon read-only; no anon write policy.
alter table service_runtime enable row level security;
drop policy if exists "service_runtime_anon_read" on service_runtime;
create policy "service_runtime_anon_read" on service_runtime for select to anon using (true);
grant select on service_runtime to anon;

-- Operator runtime config (#398): the dashboard reads current values (anon); the admin panel
-- writes with the service-role key (bypasses RLS). Anon read-only, no anon write policy.
alter table service_config enable row level security;
drop policy if exists "service_config_anon_read" on service_config;
create policy "service_config_anon_read" on service_config for select to anon using (true);
grant select on service_config to anon;

-- Operator watchlist (#398): the dashboard reads (anon) for Live-tab membership; pe-service
-- writes with the service-role key. Anon read-only, no anon write policy.
alter table service_watchlist enable row level security;
drop policy if exists "service_watchlist_anon_read" on service_watchlist;
create policy "service_watchlist_anon_read" on service_watchlist for select to anon using (true);
grant select on service_watchlist to anon;

-- Views are not RLS-bearing; the anon role still needs an explicit grant to read them.
grant select on latest_ranking to anon;
grant select on wallet_live_stats to anon;
