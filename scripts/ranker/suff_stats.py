"""Shared ``suff_stats`` frame with one row per qualifying first-buy position.

Materialize a permissive schema-one research frame with ``ranker_duck.duck_extract_positions``,
joining first buys to resolutions and schedules. A pandas tail derives the remaining columns.
The live schema-two ranker uses a certified projection and additional wallet exclusions.

Frame schema
  wallet:str(lc-hex)  market:str  outcome_id:int64  entry_ts:int64  ttr_ref:int64
  resolved_at:int64   price:float64(0,1)  payoff:float64{0,1}  dollar_size:float64>=0
  _eff:float64        c_t:float64>=1|NaN   close_proxy:float64|NaN  true_clv_close:float64|NaN

``close_proxy`` is the last observed pre-resolution trade price on the bought outcome.
``proxy_clv`` uses ``CLV = close - entry``. The price is derived once by ``materialize`` from a
DuckDB join (``trades`` last price before ``resolved_at``), so the ``proxy_clv`` estimator —
which only receives the ``ss`` frame, never a DB connection — can read it as a column. It is
NaN when the bought outcome has no pre-resolution trade; ``proxy_clv`` drops those positions.

``true_clv_close`` is the CLOB midpoint at or immediately before market close on the bought
outcome. It is derived once by ``materialize`` from a DuckDB join over the
OPTIONAL ``market_price_history`` + ``token_conditions`` views (CLOB ``source='clob'`` series,
``arg_max(price, t)`` where ``t <= LEAST(COALESCE(end_date_unix, resolved_at_unix), resolved_at_unix)``
— the scheduled close capped at resolution), so the ``true_clv`` estimator reads it as a column.
The reference follows market close. Missing CLOB series, absent optional views and ticks
predating the position's entry yield NaN. A pre-entry tick cannot represent that position's
closing line, so ``true_clv`` drops these observations.

The materialized frame is band/window-AGNOSTIC (permissive bands): each ``Criteria`` grid
point slices ttr / price-band / window downstream in pandas, which is what makes "materialize
once" compatible with the criteria grid.
"""
import sys

import numpy as np
import pandas as pd

import ranker_duck

from . import SuffStats

# Mirrors rank_72hr_buyandhold.py's --slip-cents default of 1.0 cent, or 0.01 absolute.
DEFAULT_SLIP = 0.01
# Match the effective-entry price cap in rank_72hr_buyandhold.process_wallet_positions.
_EFF_PRICE_CAP = 0.999
# Warn when fewer than this percent of positions carry a CLOB `true_clv_close` after a materialize
# in which the optional CLOB views are registered. Measured market-level coverage is about
# 63.6% and position-level coverage can be lower, so the threshold catches the degenerate /
# mis-wired case (≈0% — empty backfill or a broken join) without false-warning on the expected
# partial coverage. Canonical default in `docs/_GLOSSARY.md`.
TRUE_CLV_COVERAGE_WARN_PCT = 30
# Permissive bands allow one materialized superset to serve the whole criteria grid.
# full window, ttr >= 1s, full price range, scheduled-close TTR clock.
_PERMISSIVE = {
    "win_start": 0,
    "win_end": 2**63 - 1,
    "ttr_lo": 1,
    "ttr_secs": 2**63 - 1,
    "scheduled_only": True,
    "price_min": 0.0,
    "price_max": 1.0,
}

SUFF_STATS_COLUMNS = [
    "wallet", "market", "outcome_id", "entry_ts", "ttr_ref", "resolved_at",
    "price", "payoff", "dollar_size", "_eff", "c_t", "close_proxy", "true_clv_close",
]

# Per (market, outcome) last trade price strictly before the market's resolution — the
# ``proxy_clv`` close proxy. ``arg_max(price, ts)`` returns the latest qualifying price, which is
# a VARCHAR in the cache, hence ``TRY_CAST`` (and the NULL guard so a malformed price never wins).
_CLOSE_PROXY_SQL = """
SELECT t.market_id AS market_id, t.outcome_id AS outcome_id,
       arg_max(TRY_CAST(t.price_str AS DOUBLE), t.timestamp_unix) AS close_proxy
FROM trades t
JOIN market_resolutions r ON r.market_id = t.market_id
WHERE t.timestamp_unix < r.resolved_at_unix
  AND TRY_CAST(t.price_str AS DOUBLE) IS NOT NULL
GROUP BY t.market_id, t.outcome_id
"""

# The ``true_clv`` close is the CLOB midpoint at or before market close for each outcome.
# The bought ``outcome_id`` maps to a CLOB ``token_id`` via ``token_conditions``
# (positional ``outcome_index``; rows with NULL outcome_index are SKIPPED, never mispriced).
# ``arg_max(price, t)`` over ``source='clob'`` points with ``t <= close_ref`` returns the last
# pre-close mid; ``close_ref = LEAST(COALESCE(end_date_unix, resolved_at_unix), resolved_at_unix)``
# — the scheduled close capped at resolution. For early resolutions, the schedule alone
# can admit post-resolution or post-cutoff ticks. Capping once at resolution protects
# every in-sample cutoff because resolved_at <= as_of. Post-resolution ticks can reflect
# the known payoff. Other markets retain the scheduled close. This differs from ``close_proxy``'s
# strict ``< resolved_at_unix`` last-TRADE cutoff. ``price`` is VARCHAR, hence ``TRY_CAST`` (+ NULL
# guard so a malformed price never wins the arg_max).
_TRUE_CLV_SQL = """
SELECT mph.market_id AS market_id, tc.outcome_index AS outcome_id,
       arg_max(TRY_CAST(mph.price AS DOUBLE), mph.t) AS true_clv_close,
       MAX(mph.t) AS true_clv_t
FROM market_price_history mph
JOIN token_conditions tc
  ON tc.condition_id = mph.market_id AND tc.token_id = mph.token_id
JOIN market_resolutions r ON r.market_id = mph.market_id
LEFT JOIN market_schedules s ON s.market_id = mph.market_id
WHERE tc.outcome_index IS NOT NULL
  AND mph.source = 'clob'
  AND mph.t <= LEAST(COALESCE(s.end_date_unix, r.resolved_at_unix), r.resolved_at_unix)
  AND TRY_CAST(mph.price AS DOUBLE) IS NOT NULL
GROUP BY mph.market_id, tc.outcome_index
"""


def all_wallets(con) -> list[str]:
    """Every distinct (lowercase-hex) wallet in the ``trades`` view — the full universe."""
    return con.execute("SELECT DISTINCT wallet_hex FROM trades").df()["wallet_hex"].tolist()


def close_proxy_prices(con) -> pd.DataFrame:
    """Per (market, outcome) last pre-resolution trade price — the ``proxy_clv`` close proxy.

    Returns a frame ``[market_id, outcome_id, close_proxy]`` (one row per traded outcome that
    resolved). Joined onto the position rows by ``materialize``; positions whose outcome never
    traded before resolution get a NaN ``close_proxy``.

    # Precondition: ``con`` exposes the ``trades`` / ``market_resolutions`` views.
    """
    return con.execute(_CLOSE_PROXY_SQL).df()


def _log(msg: str) -> None:
    """Stderr progress line (stdout is reserved for the ranker's data output)."""
    print(f"[suff_stats] {msg}", file=sys.stderr)


def _relation_exists(con, name: str) -> bool:
    """True when a relation (table OR view) named ``name`` is registered on ``con``. The CLOB
    ``market_price_history`` / ``token_conditions`` views are OPTIONAL — registered only after the
    prices-history backfill + export — so the ``true_clv`` path probes for them before joining."""
    return con.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [name]
    ).fetchone()[0] > 0


def true_clv_close_prices(con) -> pd.DataFrame:
    """Return the CLOB closing midpoint for each mapped market and outcome.

    With both optional views present, the SQL returns ``market_id``, ``outcome_id``,
    ``true_clv_close`` and ``true_clv_t``. Missing views yield an empty three-column
    frame without ``true_clv_t``. Unmapped outcomes have no matching close.

    # Precondition: ``con`` exposes ``market_resolutions`` / ``market_schedules``; the CLOB views
    # (``market_price_history``, ``token_conditions``) are optional.
    """
    if not (_relation_exists(con, "market_price_history")
            and _relation_exists(con, "token_conditions")):
        return pd.DataFrame({
            "market_id": pd.Series([], dtype="object"),
            "outcome_id": pd.Series([], dtype=np.int64),
            "true_clv_close": pd.Series([], dtype=np.float64),
        })
    return con.execute(_TRUE_CLV_SQL).df()


def materialize(con, wallets: "list[str] | None" = None, *,
                slip: float = DEFAULT_SLIP, with_concurrency: bool = True) -> SuffStats:
    """Materialize the QUALIFYING first-buy superset for ``wallets`` (default: full universe).

    Reuses ``ranker_duck.duck_extract_positions`` with PERMISSIVE bands (no drift), then
    ``derive_columns``. ``with_concurrency=False`` skips the per-wallet ``c_t`` (a convenience
    column with no current consumer) for large runs.

    # Precondition: ``con`` exposes the ``trades`` / ``market_resolutions`` /
    # ``market_schedules`` views (e.g. via ``ranker_duck.get_engine``).
    """
    if wallets is None:
        wallets = all_wallets(con)
    # Join both CLV aggregates in DuckDB before transferring the frame to pandas. DuckDB can
    # spill under its memory limit, avoiding transient copies of the full position frame.
    # Left joins on (market_id, outcome_id) preserve unmatched positions. Registered views
    # reuse the canonical _CLOSE_PROXY_SQL and _TRUE_CLV_SQL definitions.
    ranker_duck.duck_extract_positions(con, wallets, **_PERMISSIVE, materialize_as="_pe_positions")
    # `_pe_positions` is now a multi-GB temp table; the try/finally guarantees it is dropped on ANY
    # subsequent failure (view build, _relation_exists probe, the join) — not just the happy path —
    # so an error never leaks the frame into a reused connection.
    try:
        con.execute(f"CREATE OR REPLACE TEMP VIEW _pe_close_proxy AS {_CLOSE_PROXY_SQL}")
        clv_views = (_relation_exists(con, "market_price_history")
                     and _relation_exists(con, "token_conditions"))
        if clv_views:
            con.execute(f"CREATE OR REPLACE TEMP VIEW _pe_true_clv AS {_TRUE_CLV_SQL}")
            # A close tick predating entry cannot represent that position's closing line.
            # Coarse CLOB history can make this common, so record the close as missing.
            true_sel = ("CASE WHEN tc.true_clv_t >= p.entry_ts THEN tc.true_clv_close END "
                        "AS true_clv_close")
            true_join = "LEFT JOIN _pe_true_clv tc USING (market_id, outcome_id)"
        else:
            # Missing CLOB views yield an all-NaN close column and an empty true_clv ranking.
            true_sel, true_join = "CAST(NULL AS DOUBLE) AS true_clv_close", ""
        raw = con.execute(
            f"SELECT p.*, cp.close_proxy, {true_sel} "
            f"FROM _pe_positions p "
            f"LEFT JOIN _pe_close_proxy cp USING (market_id, outcome_id) {true_join}"
        ).df()
    finally:
        con.execute("DROP TABLE IF EXISTS _pe_positions")
    if clv_views:
        _log_true_clv_coverage(raw)
    return derive_columns(raw, slip=slip, with_concurrency=with_concurrency)


def _log_true_clv_coverage(raw: pd.DataFrame) -> None:
    """Log the share of positions carrying a CLOB ``true_clv_close``; warn below
    ``TRUE_CLV_COVERAGE_WARN_PCT`` when the CLOB views are registered. Low coverage can
    reflect sparse data, pre-entry ticks, an empty backfill or a failed join."""
    total = len(raw)
    if total == 0:
        return
    covered = int(raw["true_clv_close"].notna().sum())
    pct = 100 * covered // total
    msg = f"true_clv: {covered}/{total} positions have a CLOB close ({pct}%)"
    if pct < TRUE_CLV_COVERAGE_WARN_PCT:
        _log(f"WARN {msg} — below {TRUE_CLV_COVERAGE_WARN_PCT}% (best-effort CLOB coverage)")
    else:
        _log(msg)


def derive_columns(raw: pd.DataFrame, *,
                   slip: float = DEFAULT_SLIP, with_concurrency: bool = True) -> SuffStats:
    """Pure tail: the raw ``duck_extract_positions`` columns -> the 13-col suff_stats schema.

    Pure (no DuckDB / no I/O) so it is unit-testable on a hand-built frame. ``close_proxy`` is
    read from ``raw`` when present (``materialize`` merges it in) else defaulted to NaN. Returns a
    default RangeIndex so a positional ``weights`` ndarray aligns with ``g.index`` inside
    estimators.
    """
    entry_ts = raw["entry_ts"].to_numpy(np.int64)
    ttr_secs = raw["ttr_secs"].to_numpy(np.int64)
    price = raw["price"].to_numpy(np.float64)
    contracts = raw["contracts"].to_numpy(np.float64)
    close_proxy = (raw["close_proxy"].to_numpy(np.float64)
                   if "close_proxy" in raw.columns else np.full(len(raw), np.nan))
    true_clv_close = (raw["true_clv_close"].to_numpy(np.float64)
                      if "true_clv_close" in raw.columns else np.full(len(raw), np.nan))

    ss = pd.DataFrame({
        "wallet": raw["wallet"].astype(str).to_numpy(),
        "market": raw["market_id"].astype(str).to_numpy(),
        "outcome_id": raw["outcome_id"].to_numpy(np.int64),
        "entry_ts": entry_ts,
        # ttr_ref = absolute per-MARKET scheduled close; the SQL emits the DURATION ttr_secs,
        # so add it to the entry timestamp to recover the absolute close.
        "ttr_ref": entry_ts + ttr_secs,
        "resolved_at": raw["resolved_at"].to_numpy(np.int64),
        "price": price,
        "payoff": raw["payoff"].to_numpy(np.float64),
        # dollar_size = price x contracts (no notional column; contracts = whole shares).
        "dollar_size": price * contracts,
        # Match the slip-adjusted entry in rank_72hr_buyandhold.process_wallet_positions.
        "_eff": np.minimum(price + slip, _EFF_PRICE_CAP),
        # close_proxy = last pre-resolution trade price on the bought outcome (proxy_clv).
        "close_proxy": close_proxy,
        # true_clv_close = CLOB mid at/just-before market close on the bought outcome (true_clv).
        "true_clv_close": true_clv_close,
    })
    ss["c_t"] = concurrency(ss) if with_concurrency else np.nan
    return ss[SUFF_STATS_COLUMNS]


def concurrency(ss: SuffStats) -> np.ndarray:
    """Entry-instant concurrency ``c_t``: # of THIS wallet's labels live at each row's ``entry_ts``.

    A label j is live over ``[entry_ts_j, ttr_ref_j]``; ``c_t_i = #{j in same wallet :
    entry_ts_j <= entry_ts_i <= ttr_ref_j}`` (includes i itself, so ``c_t >= 1``). Computed per
    wallet via two sorted-array binary searches (O(n log n) time, O(n) memory) — whale-safe.

    Convenience column only: ``uniqueness_weights`` recomputes concurrency itself over label
    spans, so the estimators do not require ``c_t``.
    """
    c = np.ones(len(ss), dtype=np.float64)
    for _, g in ss.groupby("wallet", sort=False):
        idx = g.index.to_numpy()
        starts = np.sort(g["entry_ts"].to_numpy(np.int64))
        ends = np.sort(g["ttr_ref"].to_numpy(np.int64))
        t = g["entry_ts"].to_numpy(np.int64)
        # live at instant t = (# labels started by t) - (# labels closed before t).
        started = np.searchsorted(starts, t, side="right")
        closed = np.searchsorted(ends, t, side="left")
        c[idx] = (started - closed).astype(np.float64)
    return c
