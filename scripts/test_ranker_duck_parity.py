#!/usr/bin/env python3
"""DuckDB-vs-SQLite bit-parity tests for the 72hr ranker read-layer (issue #375).

Builds one deterministic on-disk SQLite cache whose `trades` / `market_resolutions`
/ `market_schedules` declare the REAL column types (`outcome_id`/`contracts`
INTEGER, `price_str` TEXT, `winning_outcome_id` INTEGER) so DuckDB's real
BIGINT/VARCHAR behaviour is exercised, then:

  * runs pass-1 (`rank_72hr_buyandhold`) under the SQLite engine -> CSVs;
  * exports the cache to Parquet (`export_trades_parquet`);
  * runs pass-1 under the DuckDB engine -> CSVs;
  * asserts the qualifying-positions set is identical and the ranked stats are
    identical to rtol 1e-9 (the parity guarantee);
  * (pass-2 lost its DuckDB path at the #536 cutover — it reads the SQLite ranker
    price store only, so no pass-2 parity claim exists to test)
  * asserts `get_engine` auto-detect falls back to SQLite on a missing/stale snapshot.

Fixture edge cases (each must be handled identically by both engines): first-buy
dedup (a later same-market buy is ignored), a sell (side filter), out-of-window,
out-of-band, unresolved market, a non-numeric `price_str`, and an exact
`price_str="1.0"` (the open-interval `0<price<1` boundary). Timestamps within a
(wallet,market) and within a (market,outcome) tape are DISTINCT except in the
dedicated equal-timestamp tie test: tape order is total via the (timestamp_unix,
source_trade_id) secondary key (#530), so exact ties resolve identically across
engines and repeated runs — no residual.

Deterministic: fixed window + as-of + timestamps; no clock, no RNG, no network.
Requires duckdb (skips with a clear message if unavailable).

Run: `python3 scripts/test_ranker_duck_parity.py`
  or: `pytest scripts/test_ranker_duck_parity.py -v`
"""
from __future__ import annotations

import csv
import hashlib
import json
from decimal import Decimal
import math
import os
import sqlite3
import subprocess
import shutil
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import export_trades_parquet as exp  # noqa: E402
import rank_72hr_buyandhold as rk  # noqa: E402
from collections import defaultdict  # noqa: E402
from types import SimpleNamespace  # noqa: E402
import ranker_duck  # noqa: E402

try:
    import duckdb  # noqa: F401

    HAVE_DUCKDB = True
except ImportError:
    HAVE_DUCKDB = False

WIN_START_ISO = "2026-01-01"
WIN_END_ISO = "2026-04-01"  # exclusive
AS_OF_ISO = "2026-04-01"

# Numeric columns of the pass-1 ranked CSV to compare at rtol 1e-9 (NaN == NaN).
RANKED_NUMERIC = ["n", "active_months", "avg_per_active_month", "mean_gross",
                  "std_gross", "tstat_gross", "mean_net", "std_net", "tstat_net",
                  "n_eff", "hit_rate", "avg_price", "avg_ttr_hours"]


def ts(y: int, m: int, d: int, hh: int = 12) -> int:
    return int(datetime(y, m, d, hh, 0, 0, tzinfo=timezone.utc).timestamp())


def W(c: str) -> str:
    return "0x" + c * 40


_TID = iter(range(1, 10_000))


def tid() -> str:
    """Unique source_trade_id per fixture row (the real cache's PRIMARY KEY), in the
    production shape `0x` + 64 lowercase hex — the duck slice key asserts that format."""
    return f"0x{next(_TID):064x}"


# (wallet, market, outcome_id, price_str, entry_ts, winning_outcome_id) — buys.
# end_date = entry+3600 for every market -> ttr 1h (inside [30s, 72h)).
_QUALIFYING = [
    (W("a"), "MA1", 1, "0.50", ts(2026, 2, 5), 1),
    (W("a"), "MA2", 0, "0.40", ts(2026, 2, 10), 1),
    (W("a"), "MA3", 1, "0.60", ts(2026, 2, 20), 1),
    (W("a"), "MA4", 1, "0.30", ts(2026, 3, 5), 1),
    (W("a"), "MA5", 0, "0.70", ts(2026, 3, 15), 1),
    (W("b"), "MB1", 1, "0.50", ts(2026, 2, 8), 1),
    (W("b"), "MB2", 1, "0.55", ts(2026, 2, 18), 1),
    (W("b"), "MB3", 0, "0.45", ts(2026, 3, 3), 1),
    (W("b"), "MB4", 1, "0.52", ts(2026, 3, 12), 1),
    (W("c"), "MC1", 1, "0.20", ts(2026, 2, 2), 1),
    (W("c"), "MC2", 1, "0.25", ts(2026, 2, 22), 1),
    (W("c"), "MC3", 1, "0.35", ts(2026, 3, 9), 1),
    (W("c"), "MC4", 0, "0.80", ts(2026, 3, 19), 1),
]

# Rows the filters MUST drop, identically in both engines.
_NONQUALIFYING = [
    (W("a"), "MA1", 1, "0.90", ts(2026, 2, 5, 14), 1),   # later same-market buy -> first-buy keeps 0.50
    (W("a"), "MA_OOW", 1, "0.50", ts(2025, 6, 1), 1),    # entry out of window
    (W("a"), "MA_OOB", 1, "0.05", ts(2026, 2, 12), 1),   # below band
    (W("c"), "MC_BAD", 1, "notanumber", ts(2026, 2, 14), 1),  # non-numeric price
    (W("c"), "MC_ONE", 1, "1.0", ts(2026, 2, 16), 1),    # exact 1.0 -> fails 0<p<1
    (W("c"), "MC_UNRES", 1, "0.50", ts(2026, 2, 28), 1),  # market never resolved
    (W("d"), "MD_OOB", 1, "0.95", ts(2026, 2, 4), 1),    # WD: only a dropped row -> no positions
]


def build_parity_cache(path: str) -> None:
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE trades (wallet_hex TEXT, side TEXT, market_id TEXT, "
                 "outcome_id INTEGER, price_str TEXT, contracts INTEGER, timestamp_unix INTEGER, "
                 "source_trade_id TEXT PRIMARY KEY NOT NULL)")
    conn.execute("CREATE INDEX idx_trades_wallet_ts ON trades(wallet_hex, timestamp_unix)")
    conn.execute("CREATE TABLE market_resolutions (market_id TEXT, winning_outcome_id INTEGER, "
                 "resolved_at_unix INTEGER)")
    conn.execute("CREATE TABLE market_schedules (market_id TEXT, end_date_unix INTEGER)")

    markets: dict[str, tuple[int, int]] = {}
    for w, mid, oid, px, t, win in _QUALIFYING + _NONQUALIFYING:
        conn.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)",
                     (w, "buy", mid, oid, px, 100, t, tid()))
        markets.setdefault(mid, (win, t + 3600))
    # A sell that the side='buy' filter must ignore.
    conn.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)",
                 (W("a"), "sell", "MA1", 1, "0.55", 100, ts(2026, 2, 6), tid()))

    # Pass-2 tapes: a same-(market,outcome) fill ~25s after each qualifying entry, plus a
    # decoy earlier/later trade so bisect has to find the right index. DISTINCT timestamps.
    for w, mid, oid, px, t, win in _QUALIFYING:
        conn.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)",
                     (w, "buy", mid, oid, f"{float(px) + 0.01:.3f}", 50, t + 25, tid()))  # the fill
        conn.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)",
                     (W("z"), "buy", mid, oid, f"{float(px) + 0.02:.3f}", 50, t + 200, tid()))  # later decoy

    for mid, (win, end) in markets.items():
        if mid == "MC_UNRES":
            continue  # unresolved: present in schedules but never resolved
        conn.execute("INSERT INTO market_resolutions VALUES (?,?,?)", (mid, win, end + 3600))
    for mid, (win, end) in markets.items():
        conn.execute("INSERT INTO market_schedules VALUES (?,?)", (mid, end))
    conn.commit()
    conn.close()



def write_market_scope(path, condition_ids, *, end_date_min=0, completed_at=2**62, fees=None) -> str:
    """A minimal valid `pe-bootstrap market-scope` file (#784) listing `condition_ids`."""
    ids = sorted(set(condition_ids))
    proof = {"request_cursor": None, "returned_next_cursor": None, "raw_sha256": "0" * 64,
             "observed_at_unix": 0, "received_at_unix": 0, "source_at_unix": None}
    value = {
        "version": 1, "source_id": "polymarket-gamma", "schema_version": 1, "parser_version": 1,
        "recurrence": "15m", "end_date_min_unix": end_date_min, "started_at_unix": 0,
        "completed_at_unix": completed_at, "series": [{"id": "1", "slug": None}],
        "pages": [{**proof, "ordinal": 0, "kind": "series", "series_id": None, "rows": 1,
                   "url": "https://gamma/series?exclude_events=true&limit=50&offset=0"},
                  {**proof, "ordinal": 1, "kind": "events", "series_id": "1", "rows": len(ids),
                   "url": "https://gamma/events/keyset?series_id=1"}],
        "condition_ids": ids, "count": len(ids),
        "digest": hashlib.sha256("\n".join(ids).encode()).hexdigest(),
    }
    if fees is not None:
        value["fee_schedules_by_condition"] = fees
    Path(path).write_text(json.dumps(value))
    return str(path)


def fee_evidence(rate=0.01, family="crypto_fees_v2"):
    return {"feesEnabled": True, "feeType": family,
            "feeSchedule": {"rate": rate, "exponent": 1, "takerOnly": True}}


def all_markets_scope(db: str, path) -> str:
    """A scope listing every market in a fixture cache, so a test scores what it did before #784."""
    ids = set()
    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table, column in (("trades", "market_id"), ("activity_groups_v2", "condition_id"),
                              ("clob_payout_evidence_v2", "market_id")):
            if table in tables:
                ids |= {row[0] for row in conn.execute(f"SELECT DISTINCT {column} FROM {table}") if row[0]}
    # A real scope is never empty, so a market-less fixture gets one id no entry uses.
    return write_market_scope(path, ids or {"no-market"})

def run_pass1(db: str, out_dir: str, engine: str, parquet_dir: str, max_age_hours: str = "0", min_active_months: str = "2") -> int:
    os.makedirs(out_dir, exist_ok=True)
    argv = ["rank_72hr_buyandhold.py", "--db", db, "--out-dir", out_dir,
            "--universe-from-trades",
            "--win-start", WIN_START_ISO, "--win-end", WIN_END_ISO, "--as-of", AS_OF_ISO,
            "--min-avg-per-month", "1", "--min-active-months", min_active_months,
            "--target-n", "5", "--floor-tstat", "0.0", "--scheduled-only",
            "--market-scope", all_markets_scope(db, Path(out_dir) / "market_scope.json")]
    env = {"PE_RANKER_ENGINE": engine, "PE_RANKER_PARQUET_DIR": parquet_dir,
           "PE_RANKER_PARQUET_MAX_AGE_HOURS": max_age_hours}
    with mock.patch.dict(os.environ, env), mock.patch.object(sys, "argv", argv):
        return rk.main()


def _extract_positions_v2_at_6c1c78e(con, wallets, win_start, win_end):
    """`ranker_duck.duck_extract_positions_v2` exactly as at 6c1c78e: SQL, staging and streaming."""
    import pandas as pd

    traded_outcome = "list_position(json_extract_string(p.tokens_json, '$[*].token_id'), g.asset) - 1"

    def _q(s):
        return s.replace("'", "''")

    con.register(
        "universe",
        pd.DataFrame({"wallet_hex": pd.Series(list(wallets), dtype=object)}),
    )
    staged = os.path.join(
        con.execute("SELECT current_setting('temp_directory')").fetchone()[0],
        "positions_v2.parquet",
    )
    compact = con.execute("SELECT COUNT(*) FROM duckdb_views() WHERE view_name = 'projection'").fetchone()[0] > 0
    marker = "g" if compact else "r"
    source = (
        "FROM projection g " if compact else
        "FROM ranker_entries_v2 r LEFT JOIN activity_groups_v2 g "
        "ON g.source_trade_id = r.source_trade_id AND g.coverage_generation = r.activity_generation "
    ) + "LEFT JOIN clob_payout_evidence_v2 p ON p.market_id = g.condition_id "
    payout = "g" if compact else "p"
    payout_mismatch = (
        " OR g.payout_vector_json IS DISTINCT FROM p.payout_vector_json "
        "OR g.end_date_unix IS DISTINCT FROM p.end_date_unix" if compact else ""
    )
    try:
        bad = con.execute(
            f"SELECT COUNT(*) {source} "
            f"WHERE NOT regexp_full_match({marker}.source_trade_id, 'g2:[0-9a-f]{{64}}') "
            "OR g.source_trade_id IS NULL OR p.market_id IS NULL OR g.condition_id IS NULL "
            "OR g.asset IS NULL OR g.outcome_id IS NULL OR g.side != 'buy' "
            f"OR {traded_outcome} IS NULL "
            "OR TRY_CAST(g.share_amount_str AS DECIMAL(38,6)) IS NULL "
            "OR TRY_CAST(g.share_amount_str AS DECIMAL(38,6)) <= 0 "
            "OR TRY_CAST(g.price_weighted_share_amount_str AS DECIMAL(38,12)) IS NULL "
            "OR p.end_date_unix IS NULL OR p.payout_status != 'resolved' "
            "OR p.payout_vector_json NOT IN ('[\"1\",\"0\"]','[\"0\",\"1\"]',"
            "'[\"0.5\",\"0.5\"]')" + payout_mismatch
        ).fetchone()[0]
        if bad:
            raise RuntimeError(
                f"schema-two projection contains {bad} structurally invalid row(s)"
            )
        con.execute(
            "COPY (SELECT g.wallet_hex AS wallet, g.condition_id AS market_id, "
            f"{traded_outcome} AS outcome_id, g.source_time_unix AS entry_ts, "
            f"CAST({payout}.end_date_unix - g.source_time_unix AS BIGINT) AS ttr_secs, "
            "CAST(TRY_CAST(g.price_weighted_share_amount_str AS DECIMAL(38,12)) / "
            "TRY_CAST(g.share_amount_str AS DECIMAL(38,6)) AS DOUBLE) AS price, "
            "g.share_amount_str AS contracts, "
            f"CAST(json_extract_string({payout}.payout_vector_json, "
            f"'$[' || CAST({traded_outcome} AS VARCHAR) || ']') AS DOUBLE) AS payoff, "
            f"{payout}.end_date_unix AS resolved_at, {marker}.source_trade_id "
            f"{source} JOIN universe u ON u.wallet_hex = g.wallet_hex "
            f"WHERE g.source_time_unix >= {int(win_start)} AND g.source_time_unix < {int(win_end)}) "
            f"TO '{_q(staged)}' (FORMAT PARQUET)"
        )
        result = con.execute(
            f"SELECT * EXCLUDE (source_trade_id) FROM read_parquet('{_q(staged)}') "
            "ORDER BY wallet, entry_ts, source_trade_id"
        )
        while not (chunk := result.fetch_df_chunk(64)).empty:
            yield chunk
    finally:
        con.unregister("universe")
        if os.path.exists(staged):
            os.remove(staged)


def _pass_one_before_scope_sql(engine, wallets, prm):
    """Frozen schema-two loop and artifact tail from 6c1c78e, before SQL scope filtering."""
    import pandas as pd

    os.makedirs(prm.out_dir, exist_ok=True)
    summaries = []
    diag = dict(wallets_seen=len(wallets), first_buys=0, no_ref=0, ttr_fail=0, unresolved=0,
                bad_price=0, out_of_band=0, out_of_window=0, qualified=0)

    def position(row):
        return {
            "market_id": row.market_id, "outcome_id": int(row.outcome_id),
            "entry_ts": int(row.entry_ts), "ttr": int(row.ttr_secs),
            "price": float(row.price), "contracts": str(row.contracts),
            "payoff": float(row.payoff), "resolved_at": int(row.resolved_at),
        }

    with open(Path(prm.out_dir) / "qualifying_positions_72hr.csv", "w", newline="") as pos_fh:
        writer = csv.writer(pos_fh)
        writer.writerow(["wallet", "market_id", "outcome_id", "entry_ts", "ttr_secs", "price",
                         "contracts", "payoff", "gross", "net", "resolved_at"])
        total_qualified = 0
        for w, rows in rk.wallet_groups(_extract_positions_v2_at_6c1c78e(
                engine, wallets, prm.win_start, prm.win_end)):
            diag["qualified"] += len(rows)
            total_qualified += rk.process_wallet_positions(
                w, [position(row) for row in rows], prm, writer, summaries, None)

    stats = pd.DataFrame(summaries)
    stats["eligible"] = (
        (stats["avg_per_active_month"] >= prm.min_avg_per_month)
        & (stats["active_months"] >= prm.min_active_months)
        & (stats["n"] >= prm.min_trl)
        & (stats["n"] > 1)
        & stats["tstat_net"].notna()
    )
    stats = stats.sort_values("tstat_net", ascending=False, na_position="last").reset_index(drop=True)
    n_elig = int(stats["eligible"].sum())
    stats.to_csv(Path(prm.out_dir) / "ranked_72hr_buyandhold.csv", index=False)
    elig = stats[stats["eligible"]].copy().reset_index(drop=True)
    with open(Path(prm.out_dir) / "ranked_72hr_buyandhold.txt", "w") as f:
        f.write("# ranked_72hr_buyandhold — eligible wallets ranked by t-stat(net, price-aware)\n")
        f.write(f"# n_eligible={n_elig}\n")
        for wlt in elig["wallet"].tolist():
            f.write(wlt + "\n")
    return diag, total_qualified


def export(db: str, parquet_dir: str) -> None:
    argv = ["export_trades_parquet.py", "--db", db, "--out-dir", parquet_dir]
    with mock.patch.object(sys, "argv", argv):
        assert exp.main() == 0


def read_rows(path: str) -> list[dict[str, str]]:
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def _num_eq(a: str, b: str) -> bool:
    """Equal as numbers at rtol 1e-9, with '' and NaN both treated as 'absent' and equal."""
    if a == b:
        return True
    fa = float(a) if a not in ("", None) else math.nan
    fb = float(b) if b not in ("", None) else math.nan
    if math.isnan(fa) and math.isnan(fb):
        return True
    return math.isclose(fa, fb, rel_tol=1e-9, abs_tol=1e-12)


def positions_set(path: str) -> set[tuple]:
    """Qualifying positions as an order-independent set; price-derived floats rounded
    to 12 dp so the set comparison is exact while still catching real divergence."""
    out = set()
    for r in read_rows(path):
        out.add((
            r["wallet"], r["market_id"], int(r["outcome_id"]), int(r["entry_ts"]),
            int(r["ttr_secs"]), round(float(r["price"]), 12), int(r["contracts"]),
            round(float(r["payoff"]), 12), round(float(r["gross"]), 12),
            round(float(r["net"]), 12), int(r["resolved_at"]),
        ))
    return out


def whole_projection_digest(rows: list[dict]) -> str:
    """Original whole-list implementation, retained only as a test reference."""
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()


ESCAPED_ASSET = 'token"\n\\'


def payout_tokens(asset: str, outcome: int) -> str:
    """A binary market's payout token list with `asset` at index `outcome`."""
    return json.dumps([{"token_id": asset if index == outcome else f"{asset}-other"}
                       for index in range(2)])


def build_certified_cache(db: str, *, entry=ts(2026, 2, 5)) -> tuple[list[dict], int, str]:
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA user_version=2")
    conn.execute(
        "CREATE TABLE ranker_entries_v2 (source_trade_id TEXT PRIMARY KEY, "
        "activity_generation INTEGER, classifier_version INTEGER)"
    )
    conn.execute(
        "CREATE TABLE activity_groups_v2 (source_trade_id TEXT NOT NULL, "
        "coverage_generation INTEGER, wallet_hex TEXT, condition_id TEXT, asset TEXT, "
        "outcome_id INTEGER, side TEXT, share_amount_str TEXT, "
        "price_weighted_share_amount_str TEXT, source_usdc_amount_str TEXT, "
        "source_time_unix INTEGER)"
    )
    conn.execute("CREATE UNIQUE INDEX idx_activity_groups_v2_source_trade_id "
                 "ON activity_groups_v2(source_trade_id COLLATE BINARY)")
    conn.execute(
        "CREATE TABLE clob_payout_evidence_v2 (market_id TEXT PRIMARY KEY, "
        "payout_vector_json TEXT, end_date_unix INTEGER, payout_status TEXT, tokens_json TEXT)"
    )
    conn.execute(
        "CREATE TABLE activity_coverage_manifests_v2 (generation INTEGER PRIMARY KEY, "
        "reference_sha256 TEXT, wallet_count INTEGER, receipt_set_digest TEXT, "
        "aggregate_digest TEXT, source_row_count INTEGER, cursors_json TEXT, page_hashes_json TEXT, "
        "completed_at_unix INTEGER, group_count INTEGER)"
    )
    conn.execute(
        "CREATE TABLE clob_payout_coverage_manifests_v2 "
        "(generation INTEGER PRIMARY KEY, terminal_kind TEXT, completed_at_unix INTEGER, "
        "manifest_json TEXT, terminal_page_sha256 TEXT)"
    )
    conn.execute(
        "CREATE TABLE cache_v2_migration_state (singleton INTEGER PRIMARY KEY, "
        "phase TEXT, ranker_projection_count INTEGER, ranker_projection_digest TEXT, "
        "ranker_classifier_version INTEGER, fresh_collection_json TEXT)"
    )
    gid = "g2:" + "a" * 64
    conn.execute("INSERT INTO ranker_entries_v2 VALUES (?,?,?)", (gid, 7, 1))
    conn.execute(
        "INSERT INTO activity_groups_v2 VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        (gid, 7, W("a"), "condition", "token", 1, "buy", "1.250000",
         "0.500000000000", "0.490000", entry),
    )
    conn.execute(
        "INSERT INTO clob_payout_evidence_v2 VALUES (?,?,?,?,?)",
        ("condition", '[\"0.5\",\"0.5\"]', entry + 3600, "resolved",
         json.dumps([{"token_id": ESCAPED_ASSET}, {"token_id": "token"}])),
    )
    marker = json.dumps({"receipt_storage": "activity_wallet_coverage_staging_v2", "version": 1},
                        sort_keys=True, separators=(",", ":"))
    conn.execute("INSERT INTO activity_coverage_manifests_v2 VALUES (?,?,?,?,?,?,?,?,?,?)",
                 (7, "b" * 64, 1, "c" * 64, "d" * 64, 5, marker, "[]", entry, 5))
    conn.execute("INSERT INTO clob_payout_coverage_manifests_v2 VALUES (?,?,?,?,?)",
                 (8, "end_cursor", entry, "{}", "e" * 64))
    rows = [{
        "source_trade_id": gid, "activity_generation": 7,
        "classifier_version": 1, "wallet_hex": W("a"),
        "condition_id": "condition", "asset": "token", "outcome_id": 1,
        "side": "buy", "share_amount_str": "1.250000",
        "price_weighted_share_amount_str": "0.500000000000",
        "source_usdc_amount_str": "0.490000", "source_time_unix": entry,
        "payout_vector_json": '[\"0.5\",\"0.5\"]',
        "end_date_unix": entry + 3600,
    }]
    # Reverse insertion order, exact decimal strings and escaping span
    # three batches on both SQLite and the exported Parquet relation.
    for ordinal in (4, 3, 2, 1):
        row = {**rows[0], "source_trade_id": f"g2:{ordinal:064x}",
               "wallet_hex": W("b"), "asset": ESCAPED_ASSET, "outcome_id": 0}
        rows.append(row)
        conn.execute("INSERT INTO ranker_entries_v2 VALUES (?,?,?)",
                     (row["source_trade_id"], 7, 1))
        conn.execute("INSERT INTO activity_groups_v2 VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                     (row["source_trade_id"], 7, W("b"), "condition", row["asset"], 0,
                      "buy", "1.250000", "0.500000000000", "0.490000", entry))
    rows.sort(key=lambda row: row["source_trade_id"])
    conn.execute("INSERT INTO cache_v2_migration_state VALUES (?,?,?,?,?,?)",
                 (1, "finalized", len(rows), whole_projection_digest(rows), 1, '{"generation":7}'))
    # Watermark-only columns, receipts and acquisition view; the Parquet
    # exporter needs none of them.
    conn.execute("CREATE TABLE activity_wallet_coverage_staging_v2 (generation INTEGER, "
                 "wallet_hex TEXT, aggregate_count INTEGER, PRIMARY KEY (generation, wallet_hex))")
    conn.execute("INSERT INTO activity_wallet_coverage_staging_v2 VALUES (7, ?, 1), (7, ?, 4)",
                 (W("a"), W("b")))
    conn.execute("CREATE VIEW active_tradeable_wallets AS SELECT DISTINCT wallet_hex FROM activity_groups_v2")
    conn.execute("ALTER TABLE activity_groups_v2 ADD COLUMN activity_type TEXT DEFAULT 'TRADE'")
    conn.execute("ALTER TABLE clob_payout_evidence_v2 ADD COLUMN coverage_generation INTEGER DEFAULT 8")
    conn.execute("ALTER TABLE clob_payout_evidence_v2 ADD COLUMN fetched_at_unix INTEGER DEFAULT 1")
    # Re-stamping changes only generation; retained excluded history is
    # outside the current head and must not enter any equality join.
    conn.execute("UPDATE activity_groups_v2 SET coverage_generation = 1")
    conn.execute("UPDATE activity_groups_v2 SET coverage_generation = 7")
    conn.execute("INSERT INTO activity_groups_v2 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                 ("g2:" + "f" * 64, 1, W("f"), "condition", "token", 1, "buy",
                  "1.0", "0.5", "0.5", entry + 999, "TRADE"))
    conn.commit()
    conn.close()
    return rows, entry, marker


def build_format_three_cache(db: str, *, identity_version=4, classifier_version=6, asset_suffix="",
                             with_prints=False, entry=None):
    """Python-built C2-C5 fixture; activity mirrors deliberately disagree."""
    import rank_cycle_manifest as cycle

    if entry is None:
        entry = ts(2030, 3, 16, 20) if with_prints else ts(2026, 2, 5)
    rows, entry, _ = build_certified_cache(db, entry=entry)
    rows = [{**row, "classifier_version": classifier_version} for row in rows]
    rows.sort(key=lambda row: (row["wallet_hex"], row["source_time_unix"], row["source_trade_id"]))
    for index, row in enumerate(rows):
        row["condition_id"] = f"0x{index + 1:064x}"
        row["asset"] = ("tökén雪" if row["wallet_hex"] == W("a") else f"{ESCAPED_ASSET}-{index}") + asset_suffix
        row["price_weighted_share_amount_str"] = f"{Decimal('0.35') + Decimal(index) * Decimal('0.04'):.12f}"
    if with_prints:
        # Two BUY positions per day for ten days, with certified prints from another wallet.
        template = rows[0]
        rows = []
        for wallet, delay in ((W("a"), 0), (W("b"), 2)):
            for index in range(20):
                second = entry - (9 - index // 2) * 86400 + (index % 2) * 4 + delay
                notional = Decimal("0.45") + Decimal(index) * Decimal("0.001") + Decimal(delay) / 100
                # Even-indexed markets carry the 1% rate in the wrapper scope.
                # A's surcharge there is between the old and new label margins.
                usdc = notional + Decimal("0.000141") if delay == 0 and index % 2 == 0 else Decimal("0.60")
                rows.append({**template,
                             "source_trade_id": f"g2:{len(rows) + 1:064x}", "wallet_hex": wallet,
                             "condition_id": f"0x{index + 1:064x}", "asset": f"token-{index}",
                             "outcome_id": 1, "source_time_unix": second,
                             "price_weighted_share_amount_str": f"{notional:.12f}",
                             "source_usdc_amount_str": str(usdc), "payout_vector_json": '["0","1"]',
                             "end_date_unix": second - delay + 3600})
    drops = [{"cause": "conversion", "dropped_at_unix": entry - 60,
              "scope_id": "0xa", "scope_kind": "event"},
             {"cause": "underflow", "dropped_at_unix": entry,
              "scope_id": "0xb", "scope_kind": "market"}]
    encoded_drops = json.dumps(drops, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    certificates = [dict(zip(cycle.CERTIFICATE_COLUMNS, values, strict=True)) for values in (
        (W("a"), 7, entry + (4 if with_prints else 0), entry + (4 if with_prints else 0),
         100, 200, "a" * 64, "[]" if with_prints else encoded_drops),
        (W("b"), 7, entry + (6 if with_prints else 0), entry + (6 if with_prints else -3600),
         400, 800, "b" * 64, "[]"),
        (W("f"), 6, entry + 999, entry + 999, 900, 1800, "f" * 64, encoded_drops),
    )]
    identity = {"version": identity_version, "generation": 7, "base_generation": None,
                "base_manifest_sha256": None, "start_exclusive": 0, "fixed_end_unix": entry + 10,
                "wallets": [W("a"), W("b"), W("f")], "full_read_wallets": [W("a"), W("b"), W("f")],
                "deferred_wallets": [], "repair_wallets": [], "quiet_after_secs": 2_592_000,
                "repoll_period_secs": 604_800, "certified_digest": hashlib.sha256(b"[]").hexdigest()}
    identity["digest"] = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":"),
                                                  ensure_ascii=False).encode()).hexdigest()
    spool = Path(db + ".projection-v3.jsonl")
    spool.write_bytes(b"".join(json.dumps(row, sort_keys=True, separators=(",", ":"),
                                        ensure_ascii=False).encode() + b"\n" for row in rows))
    inputs = {"activity_generation": 7, "activity_reference_sha256": identity["digest"],
              "activity_aggregate_digest": "a" * 64, "activity_manifest_sha256": "b" * 64,
              "activity_identity_sha256": "c" * 64, "payout_generation": 8,
              "payout_manifest_sha256": "d" * 64, "payout_evidence_digest": "e" * 64,
              "oracle_version": 6, "certificate_digest": whole_projection_digest(certificates),
              "projection_spool": {"path_name": spool.name, "size_bytes": spool.stat().st_size,
                                   "lines": len(rows), "sha256": hashlib.sha256(spool.read_bytes()).hexdigest()}}
    with sqlite3.connect(db) as conn:
        conn.execute("ALTER TABLE cache_v2_migration_state ADD COLUMN ranker_projection_inputs_json TEXT")
        conn.execute("UPDATE cache_v2_migration_state SET ranker_classifier_version=?, fresh_collection_json=?, "
                     "ranker_projection_inputs_json=?, ranker_projection_digest=?, ranker_projection_count=?",
                     (classifier_version, json.dumps(identity), json.dumps(inputs),
                      whole_projection_digest(rows), len(rows)))
        conn.execute("ALTER TABLE clob_payout_evidence_v2 ADD COLUMN raw_page_sha256 TEXT")
        conn.execute("ALTER TABLE clob_payout_evidence_v2 ADD COLUMN neg_risk_market_id TEXT")
        conn.execute("DELETE FROM clob_payout_evidence_v2")
        markets = {row["condition_id"]: row for row in rows}
        conn.executemany("INSERT INTO clob_payout_evidence_v2 VALUES (?,?,?,?,?,?,?,?,?)",
                         [(row["condition_id"], row["payout_vector_json"], row["end_date_unix"], "resolved",
                           payout_tokens(row["asset"], row["outcome_id"]), 8, 1, "a" * 64,
                           "0xa" if row["wallet_hex"] == W("a") else None) for row in markets.values()])
        conn.execute("CREATE TABLE activity_wallet_history_v3 (wallet_hex TEXT PRIMARY KEY, generation INTEGER NOT NULL, "
                     "newest_source_unix INTEGER, newest_trade_unix INTEGER, aggregate_count INTEGER NOT NULL, "
                     "source_row_count INTEGER NOT NULL, ordered_digest TEXT NOT NULL, scope_drops_json TEXT NOT NULL)")
        conn.executemany("INSERT INTO activity_wallet_history_v3 VALUES (?,?,?,?,?,?,?,?)",
                         [tuple(row[column] for column in cycle.CERTIFICATE_COLUMNS) for row in certificates])
        conn.execute("ALTER TABLE activity_wallet_coverage_staging_v2 ADD COLUMN fixed_end_unix INTEGER")
        conn.execute("ALTER TABLE activity_wallet_coverage_staging_v2 ADD COLUMN exclusion_reason TEXT")
        conn.execute("UPDATE activity_wallet_coverage_staging_v2 SET fixed_end_unix=?", (entry + 10,))
        conn.execute("INSERT INTO activity_wallet_coverage_staging_v2 VALUES (7, ?, 0, ?, 'dormant_deferred')",
                     (W("f"), entry + 10))
        conn.execute("UPDATE activity_groups_v2 SET activity_type='REDEEM', coverage_generation=1")
    return rows, entry, certificates


# Frozen manifest reader from 982f294, before projection-only exports.
def _version_one_manifest_reader(parquet_dir: str) -> dict:
    path = os.path.join(parquet_dir, ranker_duck.V2_EXPORT_MANIFEST)
    with open(path, encoding="utf-8") as source:
        value = json.load(source)
    if value.get("version") != 1 or set(value.get("tables", {})) != {
        name.removesuffix(".parquet") for name in ranker_duck.REQUIRED_V2_PARQUET
    }:
        raise ranker_duck.SchemaTwoEngineError("schema-two export manifest has an invalid shape")
    for name in ranker_duck.REQUIRED_V2_PARQUET:
        table = name.removesuffix(".parquet")
        expected = value["tables"][table].get("sha256")
        actual = ranker_duck._sha256_file(os.path.join(parquet_dir, name))
        if expected != actual:
            raise ranker_duck.SchemaTwoEngineError(
                f"schema-two Parquet hash mismatch for {name}"
            )
    return value



def _export_certified_cache(db: str, pq: str, expected_wallets: set[str] | None = None) -> dict:
    os.makedirs(pq, exist_ok=True)
    con = duckdb.connect(config={"autoinstall_known_extensions": "false"})
    try:
        con.execute("LOAD sqlite_scanner")
        con.execute(f"ATTACH '{exp._q(os.path.abspath(db))}' AS src (TYPE sqlite, READ_ONLY)")
        raw_identity = con.execute(
            "SELECT fresh_collection_json FROM src.cache_v2_migration_state").fetchone()[0]
        three = raw_identity is not None and json.loads(raw_identity)["version"] in (4, 5)
        if three:
            # Change 4: format 3 exports the committed spool, with no marker join.
            projection = exp._export_v3_projection(con, db, pq, 100)
            payout_count = exp._export_table(con, pq, "clob_payout_evidence_v2", 100)
            exp._write_v3_export_manifest(pq, payout_count, projection)
        else:
            counts = {table: exp._export_table(con, pq, table, 100) for table in exp.V2_TABLES}
            projection = exp._verify_v2_projection(con, pq)
            exp._write_v2_export_manifest(pq, counts, projection)
        if expected_wallets is not None:
            # Retained excluded history remains audit data in activity_groups_v2;
            # neither the source nor exported ranker projection may admit it.
            if three:
                spool = Path(db).with_name(Path(db).name + ".projection-v3.jsonl")
                source_wallets = {json.loads(line)["wallet_hex"] for line in spool.read_text().splitlines()}
                exported_wallets = {row["wallet_hex"] for row in exp._compact_projection_rows(
                    con, str(Path(pq) / "projection.parquet"))}
            else:
                with sqlite3.connect(db) as source:
                    source_wallets = {wallet for (wallet,) in source.execute(
                        "SELECT g.wallet_hex FROM ranker_entries_v2 r JOIN activity_groups_v2 g "
                        "ON g.source_trade_id = r.source_trade_id "
                        "AND g.coverage_generation = r.activity_generation "
                        "JOIN clob_payout_evidence_v2 p ON p.market_id = g.condition_id")}
                exported_wallets = {row["wallet_hex"] for row in exp._projection_rows(con)}
            for prefix, wallets in (("src", source_wallets), ("exported", exported_wallets)):
                assert wallets == expected_wallets, (prefix, wallets, expected_wallets)
        return projection
    finally:
        con.close()


def assert_certified_export_wallets(db: str, expected_wallets: set[str]) -> None:
    with tempfile.TemporaryDirectory() as pq:
        _export_certified_cache(db, pq, expected_wallets)
        engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, max_age_hours=0, schema_version=2)
        try:
            assert set(rk.load_universe_from_export(engine)) == expected_wallets
        finally:
            engine.close()


def assert_certified_full_incremental_equivalence(full: str, incremental: str) -> None:
    """Called by the Rust collector scenario with its two real certified caches.

    Exercise the existing SQLite, export, DuckDB, watermark and publication
    readers against precisely the same full-versus-delta dataset as Rust.
    """
    import pandas as pd
    import push_ranking_to_supabase as publisher
    import rank_cycle_manifest as cycle

    results = []
    with tempfile.TemporaryDirectory() as tmp:
        for index, db in enumerate((full, incremental)):
            pq = str(Path(tmp) / str(index))
            projection = _export_certified_cache(db, pq)
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, max_age_hours=0, schema_version=2)
            wallets = rk.load_universe_from_export(engine)
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as sqlite:
                all_wallets = [row[0] for row in sqlite.execute("SELECT DISTINCT wallet_hex FROM activity_groups_v2")]
                last = publisher._wallet_last_trade(sqlite, all_wallets)
                newest = cycle.newest_trade_unix(sqlite)
            positions = pd.concat(ranker_duck.duck_extract_positions_v2(engine, wallets, 0, 2**62),
                                  ignore_index=True)
            engine.close()
            watermark = cycle.snapshot(Path(db), "2027-01-15", {}, {})["source_watermark"]["activity"]
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as sqlite:
                # Change 2: manifests commit fetched sets; certificates commit effective history.
                certificates = sqlite.execute(
                    "SELECT wallet_hex, generation, newest_source_unix, newest_trade_unix, "
                    "aggregate_count, source_row_count, ordered_digest, scope_drops_json "
                    "FROM activity_wallet_history_v3 WHERE generation = ? ORDER BY wallet_hex",
                    (watermark["generation"],)).fetchall()
            results.append((wallets, last, newest, positions, projection, watermark, certificates))
        a, b = results
        assert a[:3] == b[:3], "wallet universe or publisher source times changed"
        pd.testing.assert_frame_equal(a[3], b[3], check_exact=True)
        assert a[4] == b[4], "exported projection certification changed"
        assert a[6] == b[6], ("effective certified history changed", a[6], b[6])
        for field in ("generation", "count", "newest_source_unix", "wallet_count"):
            assert a[5][field] == b[5][field], field
        assert a[5]["reference_sha256"] != b[5]["reference_sha256"]
        assert a[5]["receipt_set_digest"] != b[5]["receipt_set_digest"]
        print("PASS: real full/delta caches have identical exported positions, wallet universe, publisher times and content watermarks")


PUBLICATION_VERSIONS = {"source": "polymarket-public-activity", "activity_schema": 2,
                        "activity_parser": 2, "clob_resolution_schema": 2,
                        "clob_resolution_parser": 2, "cache_schema": 2, "configuration": 1}


def _certified_publication(db: str, record: str, root: Path, index: int, process_now: int,
                           scope: str) -> tuple[dict, Path]:
    """Rank, re-rank and prepare one certified cache's publish request offline; return it and the rank folder."""
    import latency_shift_rerank as latency
    import push_ranking_to_supabase as publisher
    import rank_cycle_manifest as cycle

    day = datetime.fromtimestamp(process_now, timezone.utc).strftime("%Y-%m-%d")
    (root / "before.json").write_text("[]")
    (root / "versions.json").write_text(json.dumps(PUBLICATION_VERSIONS))
    out, parquet = root / f"rank-{index}", root / f"parquet-{index}"
    _export_certified_cache(db, str(parquet))
    snapshot = root / f"cycle-{index}.json"
    snapshot.write_text(json.dumps(cycle.snapshot(Path(db), day, PUBLICATION_VERSIONS, {})))
    argv = ["rank", "--db", db, "--out-dir", str(out), "--universe-from-trades",
            "--as-of", str(process_now), "--win-end", day, "--scheduled-only",
            "--min-trl", "20", "--min-avg-per-month", "0", "--min-active-months", "0",
            "--floor-tstat", "2.0", "--ttr-hours", "48", "--market-scope", scope]
    with mock.patch.dict(os.environ, {"PE_RANKER_ENGINE": "duck",
                                      "PE_RANKER_PARQUET_DIR": str(parquet),
                                      "PE_RANKER_PARQUET_MAX_AGE_HOURS": "0"}), \
            mock.patch.object(sys, "argv", argv):
        assert rk.main() == 0
    argv = ["latency", "--db", db, "--out-dir", str(out),
            "--ranked-csv", str(out / "ranked_72hr_buyandhold.csv"),
            "--positions-csv", str(out / "qualifying_positions_72hr.csv"),
            "--as-of", str(process_now), "--min-trl", "20",
            "--floor-tstat", "3.0",
            "--ttr-max-secs", "86400", "--before-ranking-json", str(root / "before.json"),
            "--cycle-manifest-file", str(snapshot), "--cache-stage-record", record,
            "--pipeline-versions-file", str(root / "versions.json"), "--market-scope", scope]
    with mock.patch.dict(os.environ, {"PE_RANKER_PARQUET_DIR": str(parquet)}), mock.patch.object(sys, "argv", argv):
        assert latency.main() == 0
    manifest_path = out / "oracle_manifest.json"
    with mock.patch.object(sys, "argv", ["push", "--db", db,
            "--ranked-csv", str(out / "latency_shift_ranked.csv"),
            "--manifest-file", str(manifest_path), "--market-scope", scope, "--cache-stage-record", record,
            "--cache-side-db", db, "--cache-fixed-db", str(root / f"fixed-{index}.db"),
            "--prior-cache-backup", str(root / f"prior-{index}.db")]):
        args = publisher.build_parser().parse_args()
    with mock.patch.object(publisher, "_request_once") as network:
        request = publisher.prepare_publish_request(args, process_now)
    network.assert_not_called()
    publisher.validate_publish_request(request)
    stage = json.loads(Path(record).read_text())
    assert request["cache_activation"]["expected_sha256"] == stage["cache_sha256"]
    assert stage["cache_sha256"] == hashlib.sha256(Path(db).read_bytes()).hexdigest()
    manifest = json.loads(manifest_path.read_text())
    assert request["batch"]["config_hash"] == hashlib.sha256(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return request, out


def retained_cycle_publication(pass_one: list[str], pass_two: list[str], publish: list[str],
                               finalize: list[str], process_now: int, overlapped: bool) -> None:
    """Consume an authentic retained cycle at its original paths, without rebuilding any input.

    The caller restores input bytes and supplies identical argv and clocks for each order.
    Stage 2 is the real CLI; all ranking and request serialization use production owners.
    """
    import stat
    import time
    import latency_shift_rerank as latency
    import push_ranking_to_supabase as publisher
    import ranker_duck

    record = Path(finalize[finalize.index('--stage-record') + 1])
    db = Path(finalize[finalize.index('--db') + 1])
    ready = record.parent / 'retained-stage2-ready.json'
    child = None
    try:
        if overlapped:
            assert not ready.exists() and not ready.is_symlink()
            child = subprocess.Popen([*finalize, '--ready-file', str(ready)])
            deadline = time.monotonic() + 60
            while not ready.exists():
                if child.poll() is not None:
                    assert ready.exists(), 'Stage 2 exited without readiness'
                    break
                assert time.monotonic() < deadline, 'Stage 2 readiness timed out'
                time.sleep(0.01)
            assert stat.S_ISREG(ready.lstat().st_mode)
            marker = json.loads(ready.read_bytes())
            assert marker == dict(version=1, pid=child.pid, cache_path=str(db.resolve()),
                                  stage_record=str(record))
        with mock.patch.object(sys, 'argv', ['rank', *pass_one]), \
                mock.patch.object(ranker_duck.time, 'time', return_value=process_now):
            assert rk.main() == 0
        if child is None:
            subprocess.run(finalize, check=True)
        else:
            assert child.wait(timeout=60) == 0
        with mock.patch.object(sys, 'argv', ['latency', *pass_two]), \
                mock.patch.object(ranker_duck.time, 'time', return_value=process_now):
            assert latency.main() == 0
        args = publisher.build_parser().parse_args(publish)
        with mock.patch.object(publisher, '_request_once') as network:
            request = publisher.prepare_publish_request(args, process_now)
        network.assert_not_called()
        publisher.save_publish_request(args.request_file, request)
    finally:
        if child is not None:
            if child.poll() is None:
                child.terminate()
            child.wait(timeout=60)
            if ready.exists():
                ready.unlink()


def assert_certified_seeded_publication_equivalence(
        complete: str, seeded: str, complete_record: str, seeded_record: str,
        process_now: int) -> None:
    """A seeds-only cache ranks and publishes exactly what a cache that also holds wallets trading no
    ranked market does."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        # Production takes the scope from Gamma: the ranked markets, none of the extra wallets' markets.
        scope = Path(all_markets_scope(seeded, root / "scope.json"))
        evidence = json.loads(scope.read_text())
        evidence["fee_schedules_by_condition"] = {
            condition: fee_evidence(.05, "crypto_btc_5m_15m_fees")
            for condition in evidence["condition_ids"]
        }
        scope.write_text(json.dumps(evidence, sort_keys=True))
        (a, a_out), (b, b_out) = (
            _certified_publication(db, record, root, index, process_now, str(scope))
            for index, (db, record) in enumerate(((complete, complete_record), (seeded, seeded_record))))
        for name in ("ranked_72hr_buyandhold.csv", "latency_shift_ranked.csv", "oracle_outcomes.csv"):
            assert (a_out / name).read_bytes() == (b_out / name).read_bytes(), name
        assert a["entries"] == b["entries"], "the extra wallet changed published entries"
        survivors = {row["wallet_hex"] for row in a["entries"] if row["survives"]}
        assert survivors, "no survivor to compare"
        # The survivor's entries are priced from the shared tape: each sample is the retained print
        # wallet's reference (0.25 + i in market i), not the survivor's own entry print (0.20 + i).
        with open(b_out / "oracle_outcomes.csv", newline="", encoding="utf-8") as handle:
            priced = [row for row in csv.DictReader(handle)
                      if row["wallet"] in survivors and row["outcome"] == "repriced"]
        assert priced, "no survivor entry priced from the shared tape"
        for row in priced:
            index = int(row["market_id"], 16) - 100
            assert abs(float(row["sample_price"]) - (25 + index) / 100) < 1e-9, row
        print("PASS: a seeds-only cache publishes exact entries, priced from another seed's prints")


def assert_certified_excluded_newest_is_stale(db: str, excluded: str, process_now: int) -> None:
    """AC5: an older excluded certificate cannot lend freshness to this head."""
    import push_ranking_to_supabase as publisher
    import rank_cycle_manifest as cycle

    with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as con:
        con.execute("BEGIN")
        excluded_newest = con.execute(
            "SELECT newest_trade_unix FROM activity_wallet_history_v3 WHERE wallet_hex = ?",
            (excluded,)).fetchone()[0]
        certificates = cycle.finalized_certificates(con)
        assert excluded not in certificates["wallets"]
        assert excluded_newest > certificates["newest_trade_unix"]
        assert process_now - certificates["newest_trade_unix"] > 24 * 3600
    with mock.patch.object(publisher, "_request_once") as network:
        try:
            publisher.filter_active_rows([], db, 720, 24, process_now)
        except publisher.CacheStaleError as error:
            assert "newest trade" in str(error), error
        else:
            raise AssertionError("excluded certificate supplied publisher freshness")
    network.assert_not_called()


def certified_publication_history(db: str, wallet: str, process_now: int) -> str:
    """Read freshness, eligibility, stamps and scopes for Rust mirror-damage checks."""
    import push_ranking_to_supabase as publisher

    history = {}
    result = publisher.filter_active_rows(
        [{"wallet": wallet, "survives": True}], db, 720, 24, process_now,
        publication_history=history)
    assert result[0] and result[0][0]["wallet"] == wallet
    return json.dumps({"result": result, "history": history}, sort_keys=True)


class DuckParityTest(unittest.TestCase):
    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_certified_subset_matches_full_export_through_publication(self):
        import latency_shift_rerank as latency
        import push_ranking_to_supabase as publisher
        import rank_cycle_manifest

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = str(root / "v2.db")
            rows, entry, _ = build_certified_cache(db)
            now = ts(2026, 4, 1)
            with sqlite3.connect(db) as conn:
                # Distinct markets, equal timestamps, fractional amounts, half
                # payouts, and one certified entry outside the analysis window.
                for ordinal, row in enumerate(rows):
                    row["condition_id"] = f"market-{ordinal}"
                    row["asset"] = f"token-{ordinal}"
                    row["source_time_unix"] = (
                        ts(2025, 6, 1) if ordinal == 0 else entry + (ordinal // 2) * 86400
                    )
                    row["end_date_unix"] = row["source_time_unix"] + 3600
                    row["price_weighted_share_amount_str"] = "0.125000000000" if ordinal == 1 else "0.500000000000"
                    if ordinal in (1, 3):
                        # A wallet needs two evaluable entries to be ranked at all (#588).
                        row["wallet_hex"] = W("a")
                    conn.execute(
                        "UPDATE activity_groups_v2 SET condition_id=?, asset=?, source_time_unix=?, "
                        "price_weighted_share_amount_str=?, wallet_hex=? WHERE source_trade_id=?",
                        tuple(row[k] for k in ("condition_id", "asset", "source_time_unix",
                                              "price_weighted_share_amount_str", "wallet_hex",
                                              "source_trade_id")),
                    )
                    conn.execute("INSERT INTO clob_payout_evidence_v2 VALUES (?,?,?,?,?,?,?)",
                                 (row["condition_id"], row["payout_vector_json"], row["end_date_unix"],
                                  "resolved", payout_tokens(row["asset"], row["outcome_id"]), 8, now))
                    row["source_usdc_amount_str"] = "0.51"
                    conn.execute("UPDATE activity_groups_v2 SET source_usdc_amount_str='0.51' WHERE source_trade_id=?",
                                 (row["source_trade_id"],))
                prints = []
                for ordinal, row in enumerate(rows):
                    other = W("b") if row["wallet_hex"] == W("a") else W("a")
                    print_row = {**row, "source_trade_id": f"g2:{100 + ordinal:064x}",
                                 "wallet_hex": other, "source_time_unix": row["source_time_unix"] + 2,
                                 "price_weighted_share_amount_str": f"{Decimal('0.25') + ordinal * Decimal('0.03'):.12f}",
                                 "source_usdc_amount_str": "0.50"}
                    prints.append(print_row)
                    conn.execute("INSERT INTO ranker_entries_v2 VALUES (?,?,?)", (print_row["source_trade_id"], 7, 1))
                    conn.execute("INSERT INTO activity_groups_v2 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                                 (print_row["source_trade_id"], 7, other, row["condition_id"], row["asset"], row["outcome_id"],
                                  "buy", "1.250000", print_row["price_weighted_share_amount_str"], "0.50", print_row["source_time_unix"], "TRADE"))
                rows.extend(prints)
                rows.sort(key=lambda row: row["source_trade_id"])
                conn.execute("UPDATE cache_v2_migration_state SET ranker_projection_count=?", (len(rows),))
                # Freshness MUST come from these nonprojected rows: a recent
                # SELL, an unresolved BUY, and excluded old-generation history.
                for ordinal, wallet, side, market, generation in (
                    (10, W("a"), "sell", "condition", 7),
                    (11, W("b"), "buy", "unresolved", 7),
                    (12, W("e"), "buy", "condition", 1),
                    (13, W("0"), "buy", "condition", 1),
                ):
                    conn.execute("INSERT INTO activity_groups_v2 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                                 (f"g2:{ordinal:064x}", generation, wallet, market, None, None,
                                  side, "1.0", "0.5", "0.5", now - ordinal, "TRADE"))
                conn.execute("UPDATE cache_v2_migration_state SET ranker_projection_digest=?",
                             (whole_projection_digest(rows),))
                conn.execute("UPDATE clob_payout_coverage_manifests_v2 SET completed_at_unix=?", (now,))
                conn.execute("UPDATE activity_coverage_manifests_v2 SET group_count=?", (len(rows) + 2,))
                conn.execute("UPDATE activity_wallet_coverage_staging_v2 SET aggregate_count = aggregate_count + 1")

            # Authentic version-one reference: SELECT * for every table, with
            # the original manifest shape. Never use the narrowed export helper.
            full, subset = root / "full", root / "subset"
            full.mkdir()
            con = duckdb.connect()
            con.execute("LOAD sqlite_scanner")
            con.execute(f"ATTACH '{exp._q(db)}' AS src (TYPE sqlite, READ_ONLY)")
            tables = {}
            for table in exp.V2_TABLES:
                path = full / f"{table}.parquet"
                con.execute(f"COPY (SELECT * FROM src.{table}) TO '{exp._q(str(path))}' (FORMAT PARQUET)")
                tables[table] = {"count": con.execute(f"SELECT COUNT(*) FROM src.{table}").fetchone()[0],
                                 "sha256": exp._file_sha256(str(path))}
            (full / exp.V2_EXPORT_MANIFEST).write_text(json.dumps({
                "version": 1, "tables": tables,
                "projection": {"count": len(rows), "digest": whole_projection_digest(rows),
                               "classifier_version": 1},
            }))
            self.assertEqual(_version_one_manifest_reader(str(full))["version"], 1)
            export(db, str(subset))
            with self.assertRaisesRegex(ranker_duck.SchemaTwoEngineError, "invalid shape"):
                _version_one_manifest_reader(str(subset))
            manifest = ranker_duck._load_v2_export_manifest(str(subset))
            self.assertEqual(manifest["version"], 2)
            self.assertEqual(manifest["activity_scope"], "certified_ranker_entries")
            self.assertEqual(manifest["projection"]["activity_generation"], 7)
            self.assertEqual(manifest["tables"]["activity_groups_v2"]["count"], len(rows))
            # The actual pinned sqlite_scanner delegates this plan to SQLite:
            # projection scan -> activity primary-key lookups, no activity scan.
            plan = con.execute("SELECT * FROM sqlite_query('src', ?)",
                               ["EXPLAIN QUERY PLAN " + exp.CERTIFIED_ACTIVITY_SQL]).fetchall()
            details = [r[3] for r in plan]
            self.assertTrue(any("SCAN r" in d for d in details), details)
            self.assertTrue(any("SEARCH g USING INDEX idx_activity_groups_v2_source_trade_id" in d
                                and "source_trade_id=?" in d for d in details), details)
            self.assertFalse(any("SCAN g" in d for d in details), details)
            con.execute("CREATE VIEW reduced AS SELECT * FROM read_parquet("
                        f"'{exp._q(str(subset / 'activity_groups_v2.parquet'))}')")
            expected = con.execute(exp.CERTIFIED_ACTIVITY_SQL.replace("ranker_entries_v2", "src.ranker_entries_v2")
                                   .replace("activity_groups_v2", "src.activity_groups_v2")
                                   + " ORDER BY g.source_trade_id").fetchall()
            self.assertEqual(con.execute("SELECT * FROM reduced ORDER BY source_trade_id").fetchall(), expected)
            self.assertEqual(con.execute("DESCRIBE reduced").fetchall(),
                             con.execute(f"DESCRIBE SELECT * FROM read_parquet('{exp._q(str(full / 'activity_groups_v2.parquet'))}')").fetchall())
            for table in exp.V2_TABLES:
                if table != "activity_groups_v2":
                    self.assertEqual(con.execute("SELECT * FROM read_parquet(?)", [str(full / f"{table}.parquet")]).fetchall(),
                                     con.execute("SELECT * FROM read_parquet(?)", [str(subset / f"{table}.parquet")]).fetchall())
            con.close()

            for name, value in (("before.json", []), ("cycle.json", {"cache_schema": 2}),
                                ("stage.json", {"cache_sha256": "aa"}),
                                ("versions.json", {"source": "polymarket-public-activity", "activity_schema": 2,
                                                   "activity_parser": 2, "clob_resolution_schema": 2,
                                                   "clob_resolution_parser": 2, "cache_schema": 2, "configuration": 1})):
                (root / name).write_text(json.dumps(value))
            results = []
            for pq in (full, subset):
                out = root / f"{pq.name}-rank"
                self.assertEqual(run_pass1(db, str(out), "duck", str(pq)), 0)
                argv = ["latency", "--db", db, "--ranked-csv", str(out / "ranked_72hr_buyandhold.csv"),
                        "--positions-csv", str(out / "qualifying_positions_72hr.csv"), "--out-dir", str(out),
                        "--as-of", AS_OF_ISO, "--half-life-days", "0", "--min-trl", "0",
                        "--floor-tstat", "0",
                        "--before-ranking-json", str(root / "before.json"),
                        "--cycle-manifest-file", str(root / "cycle.json"),
                        "--cache-stage-record", str(root / "stage.json"),
                        "--pipeline-versions-file", str(root / "versions.json"),
                        "--market-scope", str(out / "market_scope.json")]
                with mock.patch.dict(os.environ, {"PE_RANKER_PARQUET_DIR": str(pq)}), mock.patch.object(sys, "argv", argv):
                    self.assertEqual(latency.main(), 0)
                with mock.patch.object(sys, "argv", ["push", "--ranked-csv", str(out / "latency_shift_ranked.csv"),
                                                     "--db", db, "--manifest-file", str(out / "oracle_manifest.json"),
                                                     "--market-scope", str(out / "market_scope.json")]):
                    args = publisher.build_parser().parse_args()
                with mock.patch.object(publisher, "_request_once") as network:
                    prepared = publisher.prepare_publish_request(args, now)
                network.assert_not_called()
                results.append((out, prepared["entries"]))
            self.assertEqual(results[0][1], results[1][1])
            self.assertTrue(results[0][1])
            for filename in ("qualifying_positions_72hr.csv", "ranked_72hr_buyandhold.csv",
                             "oracle_outcomes.csv", "latency_shift_ranked.csv", "before_after_diff.json"):
                self.assertEqual((results[0][0] / filename).read_bytes(),
                                 (results[1][0] / filename).read_bytes(), filename)
            # Both wallets remain publishable solely because full SQLite
            # history retained their recent nonprojected trades.
            self.assertEqual({r["wallet_hex"]: r["last_trade_unix"] for r in results[0][1]},
                             {W("a"): now - 10, W("b"): now - 11})
            with sqlite3.connect(db) as conn:
                self.assertEqual(rank_cycle_manifest.newest_trade_unix(conn), now - 10)
            # The universe is the certified projection's wallets under either
            # export shape; full history's uncertified wallets, even one that
            # sorts first, never enter it.
            for snapshot in (full, subset):
                engine = ranker_duck.get_engine(force="duck", parquet_dir=str(snapshot),
                                                max_age_hours=0, schema_version=2)
                try:
                    self.assertEqual(rk.load_universe_from_export(engine), [W("a"), W("b")])
                finally:
                    engine.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_schema_two_pass_one_checks_the_snapshot_before_building_its_universe(self):
        # The snapshot's age bound is enforced when pass one starts, before any
        # universe is built, and no SQLite universe query runs at all.
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "v2.db"), str(Path(tmp) / "pq")
            build_certified_cache(db)
            export(db, pq)
            stale = time.time() - 5 * 3600
            os.utime(Path(pq) / "ranker_entries_v2.parquet", (stale, stale))
            with mock.patch.object(rk, "load_universe_from_export",
                                   side_effect=AssertionError("universe before the snapshot check")), \
                 mock.patch.object(rk, "load_universe_from_trades",
                                   side_effect=AssertionError("SQLite universe for schema two")):
                with self.assertRaisesRegex(ranker_duck.SchemaTwoEngineError, "stale"):
                    run_pass1(db, str(Path(tmp) / "out"), "auto", pq, max_age_hours="4")

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_subset_export_and_reader_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db, pq = str(root / "v2.db"), str(root / "pq")
            rows, _, _ = build_certified_cache(db)
            export(db, pq)
            original = json.loads((Path(pq) / exp.V2_EXPORT_MANIFEST).read_text())
            for field in ("activity_scope", "count", "activity_generation", "sha256"):
                with self.subTest(field=field):
                    changed = json.loads(json.dumps(original))
                    if field == "activity_scope":
                        changed[field] = "full_history"
                    elif field == "sha256":
                        changed["tables"]["activity_groups_v2"][field] = "0" * 64
                    else:
                        changed["projection"][field] += 1
                    (Path(pq) / exp.V2_EXPORT_MANIFEST).write_text(json.dumps(changed))
                    with self.assertRaises(ranker_duck.SchemaTwoEngineError):
                        ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            (Path(pq) / exp.V2_EXPORT_MANIFEST).write_text(json.dumps(original))
            # Mixed files and edited payload bytes fail their committed hashes.
            activity = Path(pq) / "activity_groups_v2.parquet"
            backup = activity.read_bytes()
            shutil.copyfile(Path(pq) / "ranker_entries_v2.parquet", activity)
            with self.assertRaisesRegex(ranker_duck.SchemaTwoEngineError, "hash mismatch"):
                ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            activity.write_bytes(backup)
            # SQLite affinity permits fractional REAL values in an INTEGER
            # column. A plain DuckDB cast rounds this back to the certified
            # timestamp, hiding corruption from the digest. Reject it instead.
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE activity_groups_v2 SET source_time_unix=source_time_unix+0.25 "
                             "WHERE source_trade_id=?", (rows[0]["source_trade_id"],))
            with self.assertRaisesRegex(duckdb.InvalidInputException, "invalid SQLite INTEGER"):
                export(db, pq)
            # The failing range's worker fails the export; no shard or partial file remains.
            self.assertEqual(sorted(Path(pq).glob("activity_groups_v2.parquet.tmp*")), [])
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE activity_groups_v2 SET source_time_unix=? WHERE source_trade_id=?",
                             (rows[0]["source_time_unix"], rows[0]["source_trade_id"]))
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE activity_groups_v2 SET share_amount_str='2.0' WHERE source_trade_id=?",
                             (rows[0]["source_trade_id"],))
            with self.assertRaisesRegex(ValueError, "Parquet projection count/digest"):
                export(db, pq)
            for mutation in ("UPDATE activity_groups_v2 SET coverage_generation=99 WHERE source_trade_id=?",
                             "DELETE FROM activity_groups_v2 WHERE source_trade_id=?"):
                with sqlite3.connect(db) as conn:
                    conn.execute(mutation, (rows[0]["source_trade_id"],))
                with self.assertRaisesRegex(ValueError, "Parquet count"):
                    export(db, pq)

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_attached_types_come_from_the_catalog(self):
        # The catalog reports exactly what a bind would, without the bind's index read.
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "v2.db")
            build_certified_cache(db)
            con = duckdb.connect()
            try:
                con.execute("LOAD sqlite_scanner")
                con.execute(f"ATTACH '{exp._q(db)}' AS src (TYPE sqlite, READ_ONLY)")
                for table in exp.V2_TABLES:
                    described = [(name, dtype) for name, dtype, *_ in
                                 con.execute(f"DESCRIBE SELECT * FROM src.{table}").fetchall()]
                    self.assertEqual(exp._attached_columns(con, table), described)
                with self.assertRaisesRegex(ValueError, "missing required table absent"):
                    exp._attached_columns(con, "absent")
                with self.assertRaisesRegex(ValueError, "unsupported SQLite export type x: DOUBLE"):
                    exp._typed_sqlite_query("SELECT 1", [("x", "DOUBLE")])
            finally:
                con.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_certified_activity_copy_holds_every_key_range_exactly_once(self):
        # Keys in every copy range, on each bound, and past both open ends copy
        # exactly as the single certified query copies them; shards are removed.
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "v2.db")
            build_certified_cache(db)
            extra = ["a", "g2:0", "g2:2", "g2:3", "g2:4", "g2:7", "g2:8", "g2:9", "g2:a",
                     "g2:b", "g2:c", "g2:d", "g2:e", "g2:f", "g3:"]
            with sqlite3.connect(db) as conn:
                (generation,) = conn.execute("SELECT activity_generation FROM ranker_entries_v2 LIMIT 1").fetchone()
                # The exact split values themselves, then longer keys in every range.
                bounds = [bound for bound in exp.ACTIVITY_RANGE_BOUNDS if bound]
                keys_added = bounds + [f"{prefix}{index:064x}" for index, prefix in enumerate(extra)]
                for key in keys_added:
                    conn.execute("INSERT INTO ranker_entries_v2 VALUES (?, ?, 2)", (key, generation))
                    conn.execute("CREATE TEMP TABLE copied AS SELECT * FROM activity_groups_v2 "
                                 "WHERE coverage_generation = ? LIMIT 1", (generation,))
                    conn.execute("UPDATE copied SET source_trade_id = ?", (key,))
                    conn.execute("INSERT INTO activity_groups_v2 SELECT * FROM copied")
                    conn.execute("DROP TABLE copied")
            con = duckdb.connect()
            try:
                con.execute("LOAD sqlite_scanner")
                con.execute(f"ATTACH '{exp._q(db)}' AS src (TYPE sqlite, READ_ONLY)")
                one, many = str(Path(tmp) / "one.parquet"), str(Path(tmp) / "many.parquet")
                single = exp._typed_sqlite_query(exp.CERTIFIED_ACTIVITY_SQL,
                                                 exp._attached_columns(con, "activity_groups_v2"))
                con.execute(f"COPY ({single}) TO '{exp._q(one)}' (FORMAT PARQUET)")
                exp._copy_certified_activity(con, many, 100)
                read = "SELECT * FROM read_parquet('{}') ORDER BY source_trade_id"
                copied = con.execute(read.format(many)).fetchall()
                self.assertEqual(copied, con.execute(read.format(one)).fetchall())
                self.assertEqual(con.execute(f"DESCRIBE {read.format(many)}").fetchall(),
                                 con.execute(f"DESCRIBE {read.format(one)}").fetchall())
                # A merge that cannot write fails the copy and removes its shards.
                blocked = Path(tmp) / "blocked.parquet"
                blocked.mkdir()
                with self.assertRaises(duckdb.Error):
                    exp._copy_certified_activity(con, str(blocked), 100)
                self.assertEqual(sorted(Path(tmp).glob("blocked.parquet.*")), [])
                keys = {row[0] for row in copied}
                self.assertTrue(set(keys_added) <= keys)
                self.assertEqual(sorted(Path(tmp).glob("many.parquet.*")), [])
            finally:
                con.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_empty_certified_projection_preserves_schema_and_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "v2.db"), str(Path(tmp) / "pq")
            build_certified_cache(db)
            with sqlite3.connect(db) as conn:
                conn.execute("DELETE FROM ranker_entries_v2")
                conn.execute("UPDATE cache_v2_migration_state SET ranker_projection_count=0, "
                             "ranker_projection_digest=?", (whole_projection_digest([]),))
            export(db, pq)
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                self.assertEqual(engine.execute("SELECT COUNT(*) FROM activity_groups_v2").fetchone()[0], 0)
                self.assertEqual(engine.execute("SELECT MAX(generation) FROM activity_coverage_manifests_v2")
                                 .fetchone()[0], 7)
                self.assertEqual(list(ranker_duck.duck_extract_positions_v2(engine, [], 0, 2**62)), [])
            finally:
                engine.close()

    def test_streamed_projection_digest_matches_whole_list(self) -> None:
        for rows in ([], [{"z": None, "a": 'quote"\n\\é', "amount": "1.250000"}],
                     [{"id": i, "amount": "0.500000000000"} for i in range(9)]):
            self.assertEqual(exp._projection_digest(iter(rows)),
                             (len(rows), whole_projection_digest(rows)))

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_schema_two_verified_projection_and_engine_refusal(self) -> None:
        """PASS: DuckDB 1.3.2 reads the joined exact schema-two projection;
        auto selects it, while forced SQLite is a typed refusal."""
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "v2.db")
            pq = str(Path(tmp) / "pq")
            rows, entry, marker = build_certified_cache(db)

            batch_sizes = []
            original_rows = exp._projection_rows

            class BoundedCursor:
                def __init__(self, cursor):
                    self.cursor = cursor

                def fetchmany(self, size):
                    self.assert_size(size)
                    batch = self.cursor.fetchmany(size)
                    batch_sizes.append(len(batch))
                    return batch

                @staticmethod
                def assert_size(size):
                    if size != 2:
                        raise AssertionError(f"unbounded batch: {size}")

                def fetchall(self):
                    raise AssertionError("projection must never fetchall")

            class BoundedConnection:
                def __init__(self, con):
                    self.con = con

                def execute(self, query):
                    cursor = self.con.execute(query)
                    # Schema metadata is bounded by the column count; only the
                    # actual projection data must stream through fetchmany.
                    if query.startswith("DESCRIBE "):
                        return cursor
                    return BoundedCursor(cursor)

            def bounded_rows(con):
                return original_rows(BoundedConnection(con))

            import rank_cycle_manifest
            # Both persisted encodings are copied opaquely; new markers keep
            # watermark/export metadata bounded without exporting receipt rows.
            for cursors in (marker, '[{"wallet_hex":"legacy","pages":[]}]'):
                with sqlite3.connect(db) as conn:
                    conn.execute("UPDATE activity_coverage_manifests_v2 SET cursors_json = ?", (cursors,))
                with mock.patch.object(exp, "PROJECTION_BATCH_SIZE", 2), \
                     mock.patch.object(exp, "_projection_rows", side_effect=bounded_rows):
                    export(db, pq)
                check = duckdb.connect()
                exported = check.execute("SELECT cursors_json, page_hashes_json FROM read_parquet(?)",
                                         [str(Path(pq) / "activity_coverage_manifests_v2.parquet")]).fetchone()
                self.assertEqual(exported, (cursors, "[]"))
                check.close()
                watermark = rank_cycle_manifest.snapshot(Path(db), "2026-02-05", {}, {})
                self.assertEqual(watermark["source_watermark"]["activity"]["cursor"], cursors)
                self.assertLess(len(json.dumps(watermark)), 2500)
            # Only the exported copy is read: it is certified against the
            # finalized digest, and SQLite is not traversed a second time.
            self.assertEqual(batch_sizes, [2, 2, 1, 0] * 2)
            with self.assertRaises(ranker_duck.SchemaTwoEngineError):
                ranker_duck.get_engine(force="sqlite", parquet_dir=pq, schema_version=2)
            engine = ranker_duck.get_engine(
                force="auto", parquet_dir=pq, max_age_hours=0, schema_version=2
            )
            [frame] = ranker_duck.duck_extract_positions_v2(
                engine, [W("a")], entry - 1, entry + 1
            )
            self.assertEqual(len(frame), 1)
            self.assertEqual(str(frame.iloc[0]["contracts"]), "1.250000")
            self.assertAlmostEqual(float(frame.iloc[0]["price"]), 0.4)
            self.assertAlmostEqual(float(frame.iloc[0]["payoff"]), 0.5)
            print("PASS: schema-two projection verified; SQLite refused; half payout exact")

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_schema_two_scores_the_traded_token(self) -> None:
        """PASS: a position whose stored outcome index disagrees with its traded
        token takes the token's place in the payout evidence, for both outcome
        and payoff; an asset missing from its market's tokens is a structurally
        invalid projected row (#690). FAIL: the stored index is scored, or the
        missing asset is silently dropped."""
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "v2.db")
            rows, entry, _ = build_certified_cache(db)
            # Wallet a bought "token", stored as outcome 1, but the evidence lists
            # it first and outcome 0 won.
            for row in rows:
                row["payout_vector_json"] = '["1","0"]'
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE cache_v2_migration_state SET ranker_projection_digest = ?",
                             (whole_projection_digest(rows),))
                conn.execute("UPDATE clob_payout_evidence_v2 SET payout_vector_json = ?, tokens_json = ?",
                             ('["1","0"]', json.dumps([{"token_id": "token"}, {"token_id": ESCAPED_ASSET}])))
            pq = str(Path(tmp) / "scored")
            export(db, pq)
            engine = ranker_duck.get_engine(force="auto", parquet_dir=pq, max_age_hours=0, schema_version=2)
            [frame] = ranker_duck.duck_extract_positions_v2(engine, [W("a")], entry - 1, entry + 1)
            self.assertEqual(int(frame.iloc[0]["outcome_id"]), 0)
            self.assertAlmostEqual(float(frame.iloc[0]["payoff"]), 1.0)
            with sqlite3.connect(db) as conn:
                conn.execute("UPDATE clob_payout_evidence_v2 SET tokens_json = ?",
                             (json.dumps([{"token_id": "elsewhere"}, {"token_id": ESCAPED_ASSET}]),))
            pq = str(Path(tmp) / "unmatched")
            export(db, pq)
            engine = ranker_duck.get_engine(force="auto", parquet_dir=pq, max_age_hours=0, schema_version=2)
            with self.assertRaisesRegex(RuntimeError, "structurally invalid"):
                list(ranker_duck.duck_extract_positions_v2(engine, [W("a")], entry - 1, entry + 1))
            print("PASS: pass one scores the traded token; an unmatched asset is invalid")

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_historical_schema_two_without_fresh_collection_column_exports(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "historical.db"), str(Path(tmp) / "export")
            rows, _, _ = build_certified_cache(db)
            with sqlite3.connect(db) as conn:
                conn.execute("ALTER TABLE cache_v2_migration_state DROP COLUMN fresh_collection_json")
            export(db, pq)
            manifest = json.loads((Path(pq) / exp.V2_EXPORT_MANIFEST).read_text())
            self.assertEqual(manifest["version"], 2)
            self.assertEqual(set(manifest["tables"]), set(exp.V2_TABLES))
            self.assertEqual(manifest["projection"]["count"], len(rows))
            self.assertEqual(manifest["projection"]["digest"], whole_projection_digest(rows))
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                self.assertEqual(rk.load_universe_from_export(engine), [W("a"), W("b")])
            finally:
                engine.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_compact_export_and_pass_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "candidate.db")
            rows, entry, _ = build_format_three_cache(db)
            pq = str(Path(tmp) / "custom-export")
            export(db, pq)
            manifest = json.loads((Path(pq) / exp.V2_EXPORT_MANIFEST).read_text())
            self.assertEqual(manifest["version"], 3)
            self.assertEqual(set(manifest["tables"]), {"projection", "clob_payout_evidence_v2"})
            self.assertEqual(manifest["projection"]["digest"], whole_projection_digest(rows))
            self.assertEqual(manifest["projection"]["count"], len(rows))
            self.assertEqual(manifest["projection"]["oracle_version"], 6)
            with self.assertRaisesRegex(ranker_duck.SchemaTwoEngineError, "invalid shape"):
                _version_one_manifest_reader(pq)
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                self.assertEqual(rk.load_universe_from_export(engine), [W("a"), W("b")])
                [positions] = ranker_duck.duck_extract_positions_v2(engine, [W("a")], entry - 1, entry + 1)
                self.assertEqual(int(positions.iloc[0]["outcome_id"]), 1)
                self.assertEqual(float(positions.iloc[0]["payoff"]), 0.5)
                self.assertEqual(list(exp._compact_projection_rows(engine, str(Path(pq) / "projection.parquet"))), rows)
            finally:
                engine.close()
            with mock.patch.object(rk, "greedy_max_group_sharpe", side_effect=AssertionError("unused selection")):
                self.assertEqual(run_pass1(db, str(Path(tmp) / "rank"), "duck", pq, min_active_months="1"), 0)
            ranked = read_rows(str(Path(tmp) / "rank/ranked_72hr_buyandhold.csv"))
            self.assertEqual(next(row for row in ranked if row["wallet"] == W("b"))["eligible"], "True")
            self.assertFalse((Path(tmp) / "rank/250_72hr_buyandhold_variance.txt").exists())
            self.assertFalse((Path(pq) / "activity_groups_v2.parquet").exists())
            self.assertIn("tökén雪".encode(), Path(db + ".projection-v3.jsonl").read_bytes())

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_market_scope_matches_unscoped_subsequence(self):
        import pandas as pd

        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
            rows, entry, _ = build_format_three_cache(db)
            export(db, pq)
            scope = frozenset(f"0x{index:064x}" for index in range(3, 6))
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                wallets = rk.load_universe_from_export(engine)
                unscoped = pd.concat(ranker_duck.duck_extract_positions_v2(
                    engine, wallets, entry - 1, entry + 1), ignore_index=True)
                expected = unscoped[unscoped["market_id"].isin(scope)].reset_index(drop=True)
                self.assertEqual(len(unscoped), 5)
                self.assertEqual(len(expected), 3)
                self.assertEqual(set(expected["wallet"]), {W("b")})
                scoped = pd.concat(ranker_duck.duck_extract_positions_v2(
                    engine, wallets, entry - 1, entry + 1, market_scope=scope), ignore_index=True)
                pd.testing.assert_frame_equal(scoped, expected, check_exact=True)
                all_markets = frozenset(row["condition_id"] for row in rows)
                complete = pd.concat(ranker_duck.duck_extract_positions_v2(
                    engine, wallets, entry - 1, entry + 1, market_scope=all_markets), ignore_index=True)
                pd.testing.assert_frame_equal(complete, unscoped, check_exact=True)
                for empty_scope in (frozenset(), frozenset({"not-in-the-projection"})):
                    with self.subTest(scope=empty_scope):
                        self.assertEqual(list(ranker_duck.duck_extract_positions_v2(
                            engine, wallets, entry - 1, entry + 1, market_scope=empty_scope)), [])
                self.assertEqual(engine.execute(
                    "SELECT COUNT(*) FROM duckdb_views() WHERE view_name IN ('universe', 'scope')"
                ).fetchone()[0], 0)
                self.assertFalse((Path(pq) / ".duckdb_tmp/positions_v2.parquet").exists())
            finally:
                engine.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_market_scope_still_validates_the_full_projection(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
            _, entry, _ = build_format_three_cache(db)
            export(db, pq)
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                engine.execute("CREATE TEMP TABLE damaged_projection AS SELECT * FROM projection")
                engine.execute("CREATE OR REPLACE VIEW projection AS SELECT * FROM damaged_projection")
                scope = frozenset(f"0x{index:064x}" for index in range(3, 6))
                for wallets in ([W("a"), W("b")], [W("b")]):
                    for invalid_time in (entry, entry - 2):
                        with self.subTest(wallets=wallets, invalid_time=invalid_time):
                            engine.execute("UPDATE damaged_projection SET share_amount_str='0', "
                                           "source_time_unix=? WHERE wallet_hex=?", [invalid_time, W("a")])
                            with self.assertRaisesRegex(RuntimeError, "contains 1 structurally invalid row"):
                                list(ranker_duck.duck_extract_positions_v2(
                                    engine, wallets, entry - 1, entry + 1, market_scope=scope))
                            self.assertEqual(engine.execute(
                                "SELECT COUNT(*) FROM duckdb_views() WHERE view_name IN ('universe', 'scope')"
                            ).fetchone()[0], 0)
                            self.assertFalse((Path(pq) / ".duckdb_tmp/positions_v2.parquet").exists())
            finally:
                engine.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_schema_two_window_count_matches_unscoped_extraction(self):
        for build in (build_certified_cache, build_format_three_cache):
            with self.subTest(format=build.__name__), tempfile.TemporaryDirectory() as tmp:
                db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
                _, entry, _ = build(db)
                export(db, pq)
                engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
                try:
                    for wallets, size in (([W("a"), W("b")], 5), ([W("b")], 4), ([], 0)):
                        for start, end, expected in ((entry, entry + 1, size),
                                                     (entry - 1, entry, 0), (entry + 1, entry + 2, 0)):
                            with self.subTest(wallets=wallets, start=start, end=end):
                                count = ranker_duck.count_window_positions_v2(engine, wallets, start, end)
                                self.assertEqual(count, expected)
                                self.assertEqual(count, sum(len(chunk) for chunk in
                                    ranker_duck.duck_extract_positions_v2(engine, wallets, start, end)))
                finally:
                    engine.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_scoped_pass_one_matches_frozen_loop_bytes_and_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db, pq = str(root / "candidate.db"), str(root / "export")
            build_format_three_cache(db)
            export(db, pq)
            before, after = root / "before", root / "after"
            scope = write_market_scope(root / "scope.json", [f"0x{index:064x}" for index in range(3, 6)])
            argv = ["rank_72hr_buyandhold.py", "--db", db, "--out-dir", str(before),
                    "--universe-from-trades", "--win-start", WIN_START_ISO, "--win-end", WIN_END_ISO,
                    "--as-of", AS_OF_ISO, "--min-active-months", "1", "--min-trl", "0",
                    "--min-avg-per-month", "1", "--market-scope", scope]
            with mock.patch.object(sys, "argv", argv):
                prm = rk.parse_args()
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                wallets = rk.load_universe_from_export(engine)
                with mock.patch.object(rk, "process_wallet_positions", wraps=rk.process_wallet_positions) as scored:
                    baseline_diag, total = _pass_one_before_scope_sql(engine, wallets, prm)
                self.assertEqual([(call.args[0], len(call.args[1])) for call in scored.call_args_list],
                                 [(W("a"), 1), (W("b"), 4)])
            finally:
                engine.close()
            self.assertEqual((baseline_diag["wallets_seen"], baseline_diag["qualified"], total), (2, 5, 3))
            names = ("qualifying_positions_72hr.csv", "ranked_72hr_buyandhold.csv", "ranked_72hr_buyandhold.txt")
            for name in names:
                self.assertTrue((before / name).is_file(), name)
            argv[argv.index(str(before))] = str(after)
            env = {"PE_RANKER_ENGINE": "duck", "PE_RANKER_PARQUET_DIR": pq,
                   "PE_RANKER_PARQUET_MAX_AGE_HOURS": "0"}
            with mock.patch.dict(os.environ, env), mock.patch.object(sys, "argv", argv), \
                 mock.patch.object(rk, "log") as logged, \
                 mock.patch.object(rk, "process_wallet_positions", wraps=rk.process_wallet_positions) as scored:
                self.assertEqual(rk.main(), 0)
            self.assertEqual([(call.args[0], len(call.args[1])) for call in scored.call_args_list], [(W("b"), 3)])
            self.assertEqual([call.args[0] for call in logged.call_args_list
                              if call.args[0].startswith("  diagnostics:")], [f"  diagnostics: {baseline_diag}"])
            for name in names:
                self.assertEqual((before / name).read_bytes(), (after / name).read_bytes(), name)
            positions = read_rows(str(after / names[0]))
            ranked = read_rows(str(after / names[1]))
            self.assertEqual(len(positions), 3)
            self.assertEqual({row["wallet"] for row in positions}, {W("b")})
            self.assertEqual([(row["wallet"], row["n"], row["eligible"]) for row in ranked], [(W("b"), "3", "True")])

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_identity_five_classifier_seven_exports_format_three_and_loads(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
            rows, _, _ = build_format_three_cache(db, identity_version=5, classifier_version=7)
            export(db, pq)
            manifest = ranker_duck._load_v2_export_manifest(pq)
            self.assertEqual(manifest["version"], 3)
            self.assertEqual(manifest["projection"]["classifier_version"], 7)
            self.assertEqual(manifest["projection"]["oracle_version"], 6)
            self.assertEqual(manifest["projection"]["digest"], whole_projection_digest(rows))
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                self.assertEqual(list(exp._compact_projection_rows(engine, str(Path(pq) / "projection.parquet"))), rows)
            finally:
                engine.close()
            path = Path(pq) / exp.V2_EXPORT_MANIFEST
            for field, value in (("classifier_version", 5), ("classifier_version", 8), ("oracle_version", 7)):
                with self.subTest(field=field, value=value):
                    changed = json.loads(json.dumps(manifest))
                    changed["projection"][field] = value
                    path.write_text(json.dumps(changed))
                    with self.assertRaisesRegex(ranker_duck.SchemaTwoEngineError, "scope/count/version mismatch"):
                        ranker_duck._load_v2_export_manifest(pq)

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_export_refuses_crossed_identity_classifier_pairings(self):
        for version, classifier in ((4, 7), (5, 6), (5, 8)):
            with self.subTest(version=version, classifier=classifier), tempfile.TemporaryDirectory() as tmp:
                db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
                build_format_three_cache(db, identity_version=version, classifier_version=classifier)
                with self.assertRaisesRegex(ValueError, "finalized identity/classifier"):
                    export(db, pq)
                self.assertFalse((Path(pq) / exp.V2_EXPORT_MANIFEST).exists())

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_reader_requires_complete_typed_projection_summary(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
            build_format_three_cache(db)
            export(db, pq)
            path = Path(pq) / exp.V2_EXPORT_MANIFEST
            original = json.loads(path.read_text())
            self.assertEqual(ranker_duck._load_v2_export_manifest(pq), original)
            cases = [(field, value)
                     for field in ("count", "classifier_version", "oracle_version", "activity_generation")
                     for value in (None, True, float(original["projection"][field]),
                                   str(original["projection"][field]))]
            cases += [(field, value)
                      for field in ("digest", "spool_sha256")
                      for value in (None, "a" * 63, "a" * 65, "A" * 64, "g" * 64, 64)]
            for field, value in cases:
                with self.subTest(field=field, value=value):
                    changed = json.loads(json.dumps(original))
                    if value is None:
                        del changed["projection"][field]
                    else:
                        changed["projection"][field] = value
                    path.write_text(json.dumps(changed))
                    with self.assertRaisesRegex(ranker_duck.SchemaTwoEngineError, "projection summary"):
                        ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_export_retry_uses_kept_spool_and_hashes_guard_reader(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "candidate.db")
            rows, _, _ = build_format_three_cache(db)
            pq = str(Path(tmp) / "export")
            spool = Path(db + ".projection-v3.jsonl").read_bytes()
            with mock.patch.object(exp, "_write_v3_export_manifest", side_effect=OSError("interrupted export")):
                with self.assertRaisesRegex(OSError, "interrupted export"):
                    export(db, pq)
            self.assertFalse((Path(pq) / exp.V2_EXPORT_MANIFEST).exists())
            for _ in range(2):
                export(db, pq)
                self.assertEqual(Path(db + ".projection-v3.jsonl").read_bytes(), spool)
                manifest = json.loads((Path(pq) / exp.V2_EXPORT_MANIFEST).read_text())
                self.assertEqual(manifest["projection"]["digest"], whole_projection_digest(rows))
            path = Path(pq) / "projection.parquet"
            path.write_bytes(path.read_bytes() + b"altered")
            with self.assertRaisesRegex(ranker_duck.SchemaTwoEngineError, "Parquet hash mismatch"):
                ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_spool_commitment_and_parquet_tampering_refused(self):
        values = {"dropped", "foreign", "duplicate", "altered", "reordered"}
        types = {"blob": "encode(condition_id) AS condition_id",
                 "decimal": "CAST(outcome_id AS DECIMAL(18, 0)) AS outcome_id",
                 "integer": "CAST(outcome_id AS INTEGER) AS outcome_id"}
        for mutation in ("missing", "size", "sha256", *sorted(values), *types):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as tmp:
                db = str(Path(tmp) / "candidate.db")
                rows, _, _ = build_format_three_cache(db)
                finalized = (len(rows), whole_projection_digest(rows))
                pq = str(Path(tmp) / "export")
                spool = Path(db + ".projection-v3.jsonl")
                if mutation == "missing":
                    spool.unlink()
                elif mutation == "size":
                    spool.write_bytes(spool.read_bytes() + b" ")
                elif mutation == "sha256":
                    spool.write_bytes(spool.read_bytes().replace(b"buy", b"sel"))
                if mutation in ("missing", "size", "sha256"):
                    with self.assertRaises((ValueError, FileNotFoundError)):
                        export(db, pq)
                    self.assertFalse((Path(pq) / exp.V2_EXPORT_MANIFEST).exists())
                    continue
                rendered = exp._parquet_projection_digest
                fast = []
                def tamper(con, path):
                    relation = f"read_parquet('{exp._q(path)}')"
                    if mutation == "dropped":
                        query = f"SELECT * FROM {relation} WHERE source_trade_id != '{rows[-1]['source_trade_id']}'"
                    elif mutation == "foreign":
                        query = f"SELECT * REPLACE ('{W('f')}' AS wallet_hex) FROM {relation}"
                    elif mutation == "duplicate":
                        query = f"SELECT * FROM {relation} UNION ALL SELECT * FROM {relation} LIMIT {len(rows) + 1}"
                    elif mutation == "altered":
                        query = f"SELECT * REPLACE ('1.250001' AS share_amount_str) FROM {relation}"
                    elif mutation == "reordered":
                        query = (f"SELECT * FROM {relation} "
                                 "ORDER BY wallet_hex DESC, source_time_unix DESC, source_trade_id DESC")
                    else:
                        query = f"SELECT * REPLACE ({types[mutation]}) FROM {relation}"
                    con.execute(f"COPY ({query}) TO '{exp._q(path)}.changed' (FORMAT PARQUET)")
                    os.replace(path + ".changed", path)
                    if mutation in types:
                        # Unguarded, DuckDB renders these values exactly like the finalized rows.
                        names = sorted(exp.PROJECTION_TYPES)
                        struct = "{" + ", ".join(f"'{name}': {name}" for name in names) + "}"
                        lines = [row[0] for row in con.execute(
                            f"SELECT encode(to_json({struct})) FROM {relation}").fetchall()]
                        self.assertEqual((len(lines), hashlib.sha256(b"[" + b",".join(lines) + b"]").hexdigest()),
                                         finalized)
                    fast.append(rendered(con, path))
                    return fast[-1]
                with mock.patch.object(exp, "_parquet_projection_digest", side_effect=tamper), \
                     mock.patch.object(exp, "_compact_projection_rows", wraps=exp._compact_projection_rows) as rows_read, \
                     mock.patch.object(exp, "log", wraps=exp.log) as logged:
                    if mutation == "integer":
                        export(db, pq)
                    else:
                        with self.assertRaises(ValueError if mutation in values else TypeError) as refused:
                            export(db, pq)
                        if mutation in values:
                            self.assertIn("Parquet projection count/digest mismatch", str(refused.exception))
                self.assertEqual(rows_read.call_count, 1)
                reason = "column types differ" if mutation in types else "DuckDB-rendered digest differs"
                self.assertEqual([call.args[0] for call in logged.call_args_list].count(
                    f"projection: {reason}; rechecking with per-row JSON"), 1)
                if mutation in types:
                    self.assertIsNone(fast[0])
                else:
                    self.assertNotEqual(fast[0], finalized)
                published = (Path(pq) / exp.V2_EXPORT_MANIFEST).exists()
                self.assertEqual(published, mutation == "integer")
                self.assertEqual((Path(pq) / "projection.parquet").exists(), mutation == "integer")
                if published:
                    manifest = json.loads((Path(pq) / exp.V2_EXPORT_MANIFEST).read_text())
                    self.assertEqual((manifest["projection"]["count"], manifest["projection"]["digest"]), finalized)

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_ordinary_export_uses_only_the_rendered_digest(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
            rows, _, _ = build_format_three_cache(db)
            with mock.patch.object(exp, "_parquet_projection_digest", wraps=exp._parquet_projection_digest) as fast, \
                 mock.patch.object(exp, "_compact_projection_rows", side_effect=AssertionError("per-row recheck")):
                export(db, pq)
            self.assertEqual(fast.call_count, 1)
            manifest = json.loads((Path(pq) / exp.V2_EXPORT_MANIFEST).read_text())
            self.assertEqual((manifest["projection"]["count"], manifest["projection"]["digest"]),
                             (len(rows), whole_projection_digest(rows)))

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_format_three_escape_case_difference_is_rechecked_row_by_row(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, pq = str(Path(tmp) / "candidate.db"), str(Path(tmp) / "export")
            rows, _, _ = build_format_three_cache(db, asset_suffix="\x1f")
            finalized = (len(rows), whole_projection_digest(rows))
            fast = []
            def rendered(con, path, original=exp._parquet_projection_digest):
                fast.append(original(con, path))
                return fast[-1]
            with mock.patch.object(exp, "_parquet_projection_digest", side_effect=rendered), \
                 mock.patch.object(exp, "_compact_projection_rows", wraps=exp._compact_projection_rows) as rows_read, \
                 mock.patch.object(exp, "log", wraps=exp.log) as logged:
                export(db, pq)
            # DuckDB writes \u001F where json.dumps writes \u001f: the digests differ, and the per-row path accepts.
            self.assertEqual(fast[0][0], len(rows))
            self.assertNotEqual(fast[0], finalized)
            self.assertEqual(rows_read.call_count, 1)
            messages = [call.args[0] for call in logged.call_args_list]
            self.assertEqual(messages.count("projection: DuckDB-rendered digest differs; rechecking with per-row JSON"), 1)
            manifest = json.loads((Path(pq) / exp.V2_EXPORT_MANIFEST).read_text())
            self.assertEqual((manifest["projection"]["count"], manifest["projection"]["digest"]), finalized)
            engine = ranker_duck.get_engine(force="duck", parquet_dir=pq, schema_version=2)
            try:
                self.assertEqual(list(exp._compact_projection_rows(engine, str(Path(pq) / "projection.parquet"))), rows)
            finally:
                engine.close()

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_rendered_projection_digest_matches_the_per_row_digest(self):
        names = list(exp.PROJECTION_TYPES)
        texts = ['plain', 'q"uote', 'back\\slash', 'line\nfeed', 'tab\tstop', '\x01', 'é雪', ' ', '', None,
                 '["1","0"]', '</script>', 'a/b']
        integers = [0, -1, 2**63 - 1, -2**63, None, 1793664000]
        def row(index):
            return [integers[(index + offset) % len(integers)] if exp.PROJECTION_TYPES[name] == "BIGINT"
                    else texts[(index + offset) % len(texts)] for offset, name in enumerate(names)]
        batch = 4
        fetched = []

        class BoundedCursor:
            def __init__(self, cursor):
                self.cursor = cursor

            def fetchmany(self, size):
                if size != batch:
                    raise AssertionError(f"unbounded batch: {size}")
                rows = self.cursor.fetchmany(size)
                fetched.append(len(rows))
                return rows

            def fetchall(self):
                raise AssertionError("rendered rows must never fetchall")

        class BoundedConnection:
            def __init__(self, con):
                self.con = con

            def execute(self, query):
                cursor = self.con.execute(query)
                # Column metadata is bounded; only the rendered rows must stream through fetchmany.
                if query.startswith("DESCRIBE "):
                    return cursor
                return BoundedCursor(cursor)

        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(exp, "RENDERED_BATCH_SIZE", batch):
            # DuckDB cuts row groups at 2048-row vectors: 5000 rows make three.
            for count in (0, 1, batch - 1, batch, batch + 1, 2 * batch + 1, 5000):
                path = str(Path(tmp) / f"projection-{count}.parquet")
                con = duckdb.connect()
                con.execute("CREATE TABLE p (" + ", ".join(f"{name} {kind}" for name, kind in exp.PROJECTION_TYPES.items()) + ")")
                if count:
                    con.executemany(f"INSERT INTO p VALUES ({', '.join('?' * len(names))})",
                                    [row(index) for index in range(count)])
                con.execute(f"COPY p TO '{exp._q(path)}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)")
                if count == 5000:
                    self.assertGreater(con.execute(
                        "SELECT count(DISTINCT row_group_id) FROM parquet_metadata(?)", [path]).fetchone()[0], 1)
                for threads in (1, 4):
                    with self.subTest(count=count, threads=threads):
                        con.execute(f"SET threads = {threads}")
                        expected = exp._projection_digest(exp._compact_projection_rows(con, path))
                        self.assertEqual(expected[0], count)
                        fetched.clear()
                        self.assertEqual(exp._parquet_projection_digest(BoundedConnection(con), path), expected)
                        self.assertEqual(fetched, [batch] * (count // batch)
                                         + ([count % batch] if count % batch else []) + [0])
                con.close()

    def test_v2_repaired_payouts_do_not_change_v1_ranking_or_survivors(self) -> None:
        """#544 boundary: stored repaired payouts are replay evidence only.

        The frozen v1 fixture is ranked, then every market receives a v2 payout
        vector opposite its legacy winner (plus one fifty-fifty row). The v1
        qualifying positions, metrics, survivor verdicts, and output basket must
        remain byte-identical; #545 alone may switch the economic reader.
        """
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cache.db")
            base = str(Path(tmp) / "base")
            repaired = str(Path(tmp) / "repaired")
            pq = str(Path(tmp) / "unused")
            build_parity_cache(db)
            self.assertEqual(run_pass1(db, base, "sqlite", pq), 0)

            conn = sqlite3.connect(db)
            conn.execute(
                "CREATE TABLE clob_payout_evidence_v2 ("
                "market_id TEXT PRIMARY KEY NOT NULL, "
                "is_50_50_outcome INTEGER NULL, payout_status TEXT NOT NULL, "
                "payout_vector_json TEXT NULL, closed INTEGER NULL, tokens_json TEXT NOT NULL, "
                "raw_page_sha256 TEXT NOT NULL, coverage_generation INTEGER NOT NULL, "
                "page_ordinal INTEGER NOT NULL, schema_version INTEGER NOT NULL, "
                "parser_version INTEGER NOT NULL, fetched_at_unix INTEGER NOT NULL, "
                "origin TEXT NOT NULL)"
            )
            resolutions = list(conn.execute(
                "SELECT market_id, winning_outcome_id FROM market_resolutions ORDER BY market_id"
            ))
            for index, (market_id, legacy_winner) in enumerate(resolutions):
                if index == 0:
                    is_fifty, vector = 1, '["0.5","0.5"]'
                else:
                    is_fifty = 0
                    vector = '["0","1"]' if int(legacy_winner) == 0 else '["1","0"]'
                conn.execute(
                    "INSERT INTO clob_payout_evidence_v2 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (market_id, is_fifty, "resolved", vector, 1, "[]", "a" * 64,
                     1, 0, 2, 2, 1_788_266_850, "clob_closed_walk_v2"),
                )
            conn.commit()
            conn.close()

            self.assertEqual(run_pass1(db, repaired, "sqlite", pq), 0)
            outputs = (
                "qualifying_positions_72hr.csv",
                "ranked_72hr_buyandhold.csv",
                "ranked_72hr_buyandhold.txt",
                "250_72hr_buyandhold_variance.txt",
            )
            for name in outputs:
                before = (Path(base) / name).read_bytes()
                after = (Path(repaired) / name).read_bytes()
                self.assertEqual(before, after, f"v2 payout evidence changed {name}")

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_pass1_parity(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cache.db")
            pq = str(Path(tmp) / "parquet")
            out_sql = str(Path(tmp) / "sql")
            out_duck = str(Path(tmp) / "duck")
            build_parity_cache(db)
            with sqlite3.connect(db) as conn:
                # Neither may count: a sell before the first buy, and a market that ended without a winner.
                bought = ts(2026, 2, 5)
                conn.executemany("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)", [
                    (W("a"), "sell", "MA1", 1, "0.55", 100, bought - 60, tid()),
                    (W("a"), "buy", "VOID", 1, "0.50", 100, bought, tid())])
                conn.execute("INSERT INTO market_resolutions VALUES ('VOID', NULL, ?)", (bought + 7200,))
                conn.execute("INSERT INTO market_schedules VALUES ('VOID', ?)", (bought + 3600,))

            self.assertEqual(run_pass1(db, out_sql, "sqlite", pq), 0)
            export(db, pq)
            self.assertEqual(run_pass1(db, out_duck, "duck", pq), 0)

            # AC (#530): the exported snapshot carries source_trade_id with zero NULLs
            # — the tie key must exist and be total in the DuckDB path's real input.
            import duckdb as _d
            nn = _d.connect().execute(
                f"SELECT count(*) FILTER (WHERE source_trade_id IS NULL), count(*) "
                f"FROM read_parquet('{pq}/trades.parquet')").fetchone()
            self.assertEqual(nn[0], 0, "NULL source_trade_id in exported snapshot")
            self.assertGreater(nn[1], 0)

            # AC: identical qualifying-positions SET.
            ps_sql = positions_set(str(Path(out_sql) / "qualifying_positions_72hr.csv"))
            ps_duck = positions_set(str(Path(out_duck) / "qualifying_positions_72hr.csv"))
            pos_ok = ps_sql == ps_duck
            print(f"{'PASS' if pos_ok else 'FAIL'}: pass1_positions_identical "
                  f"(sqlite={len(ps_sql)}, duck={len(ps_duck)}, "
                  f"sym_diff={len(ps_sql ^ ps_duck)})")
            self.assertTrue(pos_ok, f"positions diverge: {ps_sql ^ ps_duck}")

            # AC: identical ranked stats (rtol 1e-9), same wallets, same tstat order.
            r_sql = {r["wallet"]: r for r in read_rows(str(Path(out_sql) / "ranked_72hr_buyandhold.csv"))}
            r_duck_rows = read_rows(str(Path(out_duck) / "ranked_72hr_buyandhold.csv"))
            r_duck = {r["wallet"]: r for r in r_duck_rows}
            self.assertEqual(set(r_sql), set(r_duck), "ranked wallet sets differ")
            ranked_ok = True
            for w in r_sql:
                for col in RANKED_NUMERIC:
                    if not _num_eq(r_sql[w][col], r_duck[w][col]):
                        ranked_ok = False
                        print(f"  RANK DIVERGE {w}.{col}: {r_sql[w][col]} != {r_duck[w][col]}")
                if r_sql[w]["eligible"] != r_duck[w]["eligible"]:
                    ranked_ok = False
            # tstat_net descending order must match (deterministic given identical stats)
            order_sql = [r["wallet"] for r in
                         read_rows(str(Path(out_sql) / "ranked_72hr_buyandhold.csv"))]
            order_duck = [r["wallet"] for r in r_duck_rows]
            order_ok = order_sql == order_duck
            print(f"{'PASS' if ranked_ok and order_ok else 'FAIL'}: pass1_ranked_identical "
                  f"(wallets={len(r_sql)}, rtol=1e-9, order_match={order_ok})")
            self.assertTrue(ranked_ok, "ranked stats diverge beyond rtol 1e-9")
            self.assertTrue(order_ok, f"ranked order differs: {order_sql} != {order_duck}")

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_duck_firstbuy_tie_is_atomic(self) -> None:
        """Two buys for the SAME (wallet, market) at the SAME timestamp but DIFFERENT
        outcome_id/price/contracts: the GROUP BY `arg_min(struct_pack(...))` dedup (#387) must
        return ONE source row's columns ATOMICALLY — never a frankenrow mixing columns across
        the tied rows. #530 Phase C: the tie now resolves DETERMINISTICALLY to the row with
        the smaller `source_trade_id` (the (ts, id-slices) arg_min key), so exactly one
        specific row passes — the previously-accepted "either row" is a regression."""
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "tie.db")
            pq = str(Path(tmp) / "pq")
            t = ts(2026, 2, 10)
            conn = sqlite3.connect(db)
            conn.execute("CREATE TABLE trades (wallet_hex TEXT, side TEXT, market_id TEXT, "
                         "outcome_id INTEGER, price_str TEXT, contracts INTEGER, timestamp_unix INTEGER, "
                         "source_trade_id TEXT PRIMARY KEY NOT NULL)")
            conn.execute("CREATE TABLE market_resolutions (market_id TEXT, winning_outcome_id INTEGER, "
                         "resolved_at_unix INTEGER)")
            conn.execute("CREATE TABLE market_schedules (market_id TEXT, end_date_unix INTEGER)")
            conn.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)", (W("a"), "buy", "M1", 0, "0.30", 100, t, tid()))
            conn.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)", (W("a"), "buy", "M1", 1, "0.70", 200, t, tid()))
            conn.execute("INSERT INTO market_resolutions VALUES (?,?,?)", ("M1", 1, t + 7200))
            conn.execute("INSERT INTO market_schedules VALUES (?,?)", ("M1", t + 3600))
            conn.commit()
            conn.close()
            export(db, pq)
            con = ranker_duck.get_engine(force="duck", parquet_dir=pq, max_age_hours=0)
            df = ranker_duck.duck_extract_positions(
                con, [W("a")], ts(2026, 1, 1), ts(2026, 4, 1), 30, 259200, True, 0.0, 1.0)
            self.assertEqual(len(df), 1, "expected exactly one first-buy position")
            row = df.iloc[0]
            got = (int(row["outcome_id"]), round(float(row["price"]), 9), int(row["contracts"]))
            # First-inserted row has the smaller sequential source_trade_id -> it wins.
            print(f"{'PASS' if got == (0, 0.30, 100) else 'FAIL'}: duck_firstbuy_tie_atomic (picked {got})")
            self.assertEqual(got, (0, 0.30, 100),
                             f"tie must resolve to the min-source_trade_id row, got {got}")

    def test_tie_deterministic_across_engines_and_insertion_order(self) -> None:
        """#530 Phase C acceptance: equal-timestamp first-buy ties resolve to the row with
        the smaller source_trade_id in BOTH engines, regardless of physical insertion order.
        Two dbs carry the same two tied rows inserted in opposite orders; the SQLite scan
        (rank_72hr_buyandhold.scan_and_filter_sqlite) and the DuckDB extraction must all
        pick the identical row — eliminating the measured ±11-wallet churn class.

        The id pairs differ at BOUNDARY-SENSITIVE hex digits: the last digit of each of
        the duck key's four 16-digit slices plus the first digit of the last slice. A
        slice offset/length typo (e.g. 35 -> 34 in ranker_duck's fb0 key) leaves some
        digit uncovered, turning exactly one of these pairs insertion-order-dependent —
        so this test regression-pins the slice arithmetic, not just h4."""
        t = ts(2026, 2, 10)

        def pair_at(hex_idx: int) -> tuple[str, str]:
            """Two production-shape ids equal everywhere except hex digit `hex_idx`
            (0-based within the 64 digits after '0x'): lo has '1' there, hi has '2'."""
            base = ["0"] * 64
            base[hex_idx] = "1"
            lo = "0x" + "".join(base)
            base[hex_idx] = "2"
            return lo, "0x" + "".join(base)

        # h1 last digit, h2 last, h3 last, h4 first, h4 last.
        boundary_digits = (15, 31, 47, 48, 63)
        want = (1, "0.70", 200)  # the min-source_trade_id row carries the 0.70 side

        for hex_idx in boundary_digits:
            tid_lo, tid_hi = pair_at(hex_idx)
            rows = [(tid_hi, 0, "0.30", 100), (tid_lo, 1, "0.70", 200)]
            self._assert_tie_pick(t, rows, want, f"digit{hex_idx}")

    def _assert_tie_pick(self, t, rows, want, label) -> None:
        for order_name, insert_rows in ((f"{label}/forward", rows),
                                        (f"{label}/reversed", rows[::-1])):
            with tempfile.TemporaryDirectory() as tmp:
                db = str(Path(tmp) / "tie.db")
                pq = str(Path(tmp) / "pq")
                conn = sqlite3.connect(db)
                conn.execute("CREATE TABLE trades (wallet_hex TEXT, side TEXT, market_id TEXT, "
                             "outcome_id INTEGER, price_str TEXT, contracts INTEGER, "
                             "timestamp_unix INTEGER, source_trade_id TEXT PRIMARY KEY NOT NULL)")
                conn.execute("CREATE TABLE market_resolutions (market_id TEXT, "
                             "winning_outcome_id INTEGER, resolved_at_unix INTEGER)")
                conn.execute("CREATE TABLE market_schedules (market_id TEXT, end_date_unix INTEGER)")
                for stid, oid, price, qty in insert_rows:
                    conn.execute(
                        "INSERT INTO trades (wallet_hex, side, market_id, outcome_id, price_str, "
                        "contracts, timestamp_unix, source_trade_id) VALUES (?,?,?,?,?,?,?,?)",
                        (W("a"), "buy", "M1", oid, price, qty, t, stid))
                conn.execute("INSERT INTO market_resolutions VALUES (?,?,?)", ("M1", 1, t + 7200))
                conn.execute("INSERT INTO market_schedules VALUES (?,?)", ("M1", t + 3600))
                conn.commit()

                # SQLite engine pick — a namespace carrying exactly the fields
                # scan_and_filter_sqlite reads (the real Params has unrelated CLI fields).
                prm = SimpleNamespace(win_start=ts(2026, 1, 1), win_end=ts(2026, 4, 1),
                                      scheduled_only=True, min_ttr_secs=30,
                                      ttr_secs=259200, price_min=0.0, price_max=1.0)
                res = {"M1": (1, t + 7200)}
                sched = {"M1": t + 3600}
                diag = defaultdict(int)
                pos = rk.scan_and_filter_sqlite(conn, W("a"), prm, res, sched, diag)
                conn.close()
                self.assertEqual(len(pos), 1)
                sq = (int(pos[0]["outcome_id"]), f'{pos[0]["price"]:.2f}', int(pos[0]["contracts"]))

                # DuckDB engine pick.
                export(db, pq)
                con = ranker_duck.get_engine(force="duck", parquet_dir=pq, max_age_hours=0)
                df = ranker_duck.duck_extract_positions(
                    con, [W("a")], ts(2026, 1, 1), ts(2026, 4, 1), 30, 259200, True, 0.0, 1.0)
                self.assertEqual(len(df), 1)
                r = df.iloc[0]
                dk = (int(r["outcome_id"]), f'{float(r["price"]):.2f}', int(r["contracts"]))

                self.assertEqual(sq, want, f"[{order_name}] SQLite pick {sq} != {want}")
                self.assertEqual(dk, want, f"[{order_name}] DuckDB pick {dk} != {want}")
                print(f"PASS: tie deterministic [{order_name}]: both engines picked {want}")

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_slice_key_premise_rejects_malformed_ids(self) -> None:
        """The duck extract must halt with RuntimeError BEFORE running the slice-key query
        when any source_trade_id is not `0x` + 64 lowercase hex — pinning the fail-closed
        guard for all three malformation classes, including short-but-hex (which would
        CAST silently but order differently from the SQLite engine's TEXT comparison)."""
        import duckdb as _d

        for label, bad_id in (("short-hex", "0xabc"),
                              ("uppercase", "0x" + "A" * 64),
                              ("non-hex", "t-lo")):
            con = _d.connect()
            con.execute("CREATE TABLE trades(wallet_hex VARCHAR, side VARCHAR, "
                        "market_id VARCHAR, outcome_id BIGINT, price_str VARCHAR, "
                        "contracts BIGINT, timestamp_unix BIGINT, "
                        "source_trade_id VARCHAR NOT NULL)")
            con.execute("INSERT INTO trades VALUES ('0xa','buy','M1',1,'0.50',10,1000,?)",
                        [bad_id])
            with self.assertRaisesRegex(RuntimeError, "premise violated",
                                        msg=f"{label} id must halt the extract"):
                ranker_duck.duck_extract_positions(
                    con, ["0xa"], 0, 2_000_000_000, 30, 259200, True, 0.0, 1.0)
            con.close()
            print(f"PASS: slice-key premise rejects {label}")

    def test_bad_threads_env_falls_back(self) -> None:
        """A non-integer PE_RANKER_DUCKDB_THREADS (operator typo) must NOT crash get_engine —
        it falls back to the default thread cap, since this runs before any SQLite fallback
        (#387)."""
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "c.db")
            pq = str(Path(tmp) / "pq")
            build_parity_cache(db)
            export(db, pq)
            with mock.patch.dict(os.environ, {"PE_RANKER_DUCKDB_THREADS": "auto"}):
                con = ranker_duck.get_engine(force="duck", parquet_dir=pq, max_age_hours=0)
            print(f"{'PASS' if con is not None else 'FAIL'}: bad_threads_env_falls_back")
            self.assertIsNotNone(con, "get_engine crashed on non-integer PE_RANKER_DUCKDB_THREADS")

    @unittest.skipUnless(HAVE_DUCKDB, "duckdb not installed")
    def test_autodetect_falls_back(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            empty = str(Path(tmp) / "no_parquet")
            os.makedirs(empty, exist_ok=True)
            # Missing snapshot -> auto returns None (SQLite fallback).
            miss = ranker_duck.get_engine(force="auto", parquet_dir=empty, max_age_hours=4)
            # Stale snapshot -> auto returns None even though files exist.
            db = str(Path(tmp) / "c.db")
            pq = str(Path(tmp) / "pq")
            build_parity_cache(db)
            export(db, pq)
            old = 0.0  # 1970 -> definitely older than 4h
            for n in ranker_duck.REQUIRED_PARQUET:
                os.utime(str(Path(pq) / n), (old, old))
            stale = ranker_duck.get_engine(force="auto", parquet_dir=pq, max_age_hours=4)
            # Forced sqlite -> None regardless.
            forced = ranker_duck.get_engine(force="sqlite", parquet_dir=pq, max_age_hours=0)
            ok = miss is None and stale is None and forced is None
            print(f"{'PASS' if ok else 'FAIL'}: autodetect_falls_back "
                  f"(missing={miss is None}, stale={stale is None}, forced_sqlite={forced is None})")
            self.assertTrue(ok)


class BulkRootFence(unittest.TestCase):
    def test_remaining_cache_openers_refuse_before_queries_or_writes(self):
        import runpy
        import backfill_end_dates
        import clob_vs_polygon_reconciliation as reconciliation
        import clob_winner_outcome_id_check as winner_check
        import edge_persistence_walkforward
        import holdcheck_oos_72hr
        import probe_gamma_ua

        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "bulk.db"
            empty = Path(tmp) / "empty.txt"
            empty.write_text("")
            with sqlite3.connect(db) as connection:
                connection.executescript("""PRAGMA user_version=-2;
                    CREATE TABLE token_conditions (condition_id TEXT, outcome_index INTEGER, token_id TEXT);
                    INSERT INTO token_conditions VALUES ('condition', 0, 'token');""")
            before = db.read_bytes()
            readers = (
                ("edge persistence", lambda: edge_persistence_walkforward.load_positions(db)),
                ("anchor probe", lambda: probe_gamma_ua.load_anchor_ids(str(db), 1)),
                ("reconciliation", lambda: reconciliation._open_ro(str(db))),
            )
            for name, read in readers:
                with self.subTest(boundary=name), self.assertRaisesRegex(ValueError, "resume cache-populate-activity-v2 --bulk-root"):
                    read()
            with mock.patch.object(backfill_end_dates, "DB", str(db)), self.assertRaisesRegex(ValueError, "unfinished bulk root"):
                backfill_end_dates.main()
            with mock.patch.object(sys, "argv", ["holdcheck", "--db", str(db), "--universe", str(empty)]), self.assertRaisesRegex(ValueError, "unfinished bulk root"):
                holdcheck_oos_72hr.main()
            # The historical OOS script executes at import and has a fixed DB path.
            # Redirect only its connection to the real fenced fixture, not its SQL.
            connect = sqlite3.connect
            with mock.patch.object(sqlite3, "connect", side_effect=lambda *a, **k: connect(db)), self.assertRaisesRegex(ValueError, "unfinished bulk root"):
                runpy.run_path(str(Path(__file__).with_name("oos_gamma.py")))
            with mock.patch.object(reconciliation, "load_or_fetch", return_value={}), self.assertRaisesRegex(ValueError, "unfinished bulk root"):
                winner_check.main(["--db", str(db)])
            self.assertEqual(db.read_bytes(), before)

    def test_bulk_root_refused_by_python_cache_consumers(self):
        """Private -2 cannot fall through to any schema-one cache consumer."""
        from partial_backfill_wallets import partial_backfill_wallets
        from push_ranking_to_supabase import _cache_schema, CacheStaleError
        from rank_cycle_manifest import snapshot, candidate_targets
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "bulk.db"
            with sqlite3.connect(db) as connection:
                connection.execute("PRAGMA user_version=-2")
                for read in (partial_backfill_wallets, _cache_schema):
                    with self.assertRaisesRegex((ValueError, CacheStaleError), "unfinished bulk root"):
                        read(connection)
            for read in (
                lambda: snapshot(db, "2026-09-17", {}, {}),
                lambda: candidate_targets(db, db),
            ):
                with self.assertRaisesRegex(ValueError, "unfinished bulk root"):
                    read()
            # Entry points must refuse before producing a legacy export/rank.
            import subprocess
            for script, args in (
                ("export_trades_parquet.py", ["--out-dir", str(Path(tmp) / "export")]),
                ("rank_72hr_buyandhold.py", ["--out-dir", str(Path(tmp) / "rank"), "--universe-from-trades",
                                             "--market-scope", write_market_scope(Path(tmp) / "scope.json", ["0xa"])]),
                ("latency_shift_rerank.py", ["--out-dir", str(Path(tmp) / "rerank"), "--ranked-csv", "unused.csv",
                                             "--positions-csv", "unused.csv", "--market-scope", "unused.json"]),
            ):
                result = subprocess.run([sys.executable, str(Path(__file__).with_name(script)), "--db", str(db), *args], capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("unfinished bulk root", result.stderr)



class MarketScopeLoad(unittest.TestCase):
    """`ranker_duck.load_market_scope` accepts only a complete, self-consistent scope file (#784)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "scope.json"

    def tearDown(self):
        self.tmp.cleanup()

    def two_series(self) -> dict:
        """Two series; the second walks two pages linked by a cursor."""
        value = json.loads(Path(write_market_scope(self.path, ["0xb", "0xa"])).read_text())
        series, events = value["pages"]
        value["series"] = [{"id": "2", "slug": None}, {"id": "11", "slug": None}]
        value["pages"] = [series,
                          {**events, "ordinal": 1, "series_id": "2"},
                          {**events, "ordinal": 2, "series_id": "11", "returned_next_cursor": "c1"},
                          {**events, "ordinal": 3, "series_id": "11", "request_cursor": "c1"}]
        return value

    def load(self, value: dict):
        self.path.write_text(json.dumps(value))
        return ranker_duck.load_market_scope(str(self.path))

    def test_v1_membership_reader_ignores_fee_evidence(self):
        scope = self.two_series()
        legacy = self.load(scope)
        scope["fee_schedules_by_condition"] = ["invalid", "fee", "evidence"]
        self.assertEqual(self.load(scope), legacy)

    def test_valid_scope_returns_ids_and_summary(self):
        ids, summary = self.load(self.two_series())
        self.assertEqual(ids, frozenset({"0xa", "0xb"}))
        self.assertEqual(summary, {"recurrence": "15m", "count": 2, "digest": hashlib.sha256(b"0xa\n0xb").hexdigest(),
                                   "end_date_min_unix": 0, "completed_at_unix": 2**62})

    def test_every_broken_part_is_refused(self):
        def ids(value, new):
            value["condition_ids"] = new
            value["count"] = len(new)
            value["digest"] = hashlib.sha256("\n".join(new).encode()).hexdigest()
        cases = {
            "version": lambda v: v.update(version=2),
            "boolean version": lambda v: v.update(version=True),
            "float ordinal": lambda v: v["pages"][1].update(ordinal=1.0),
            "no listing": lambda v: [v["pages"].pop(0)] and [p.update(ordinal=i) for i, p in enumerate(v["pages"])],
            "listing too long": lambda v: v["pages"][0].update(rows=51),
            "negative rows": lambda v: v["pages"][0].update(rows=-1),
            "missing cursor field": lambda v: v["pages"][3].pop("returned_next_cursor"),
            "recurrence": lambda v: v.update(recurrence="hourly"),
            "times": lambda v: v.update(started_at_unix=2**63),
            "count": lambda v: v.update(count=3),
            "digest": lambda v: v.update(digest="0" * 64),
            "unsorted": lambda v: ids(v, ["0xb", "0xa"]),
            "duplicate": lambda v: ids(v, ["0xa", "0xa"]),
            "empty id": lambda v: ids(v, ["", "0xa"]),
            "no ids": lambda v: ids(v, []),
            "series order": lambda v: v["series"].reverse(),
            "page hash": lambda v: v["pages"][1].update(raw_sha256="xyz"),
            "page time": lambda v: v["pages"][1].pop("observed_at_unix"),
            "ordinal gap": lambda v: v["pages"][2].update(ordinal=7),
            "listing unfinished": lambda v: v["pages"][0].update(rows=50),
            "listing offset": lambda v: v["pages"][0].update(url="https://gamma/series?offset=50"),
            "chain cursor": lambda v: v["pages"][3].update(request_cursor="other"),
            "chain unfinished": lambda v: v["pages"][3].update(returned_next_cursor="c2"),
            "missing chain": lambda v: v["pages"].pop(1) and [p.update(ordinal=i) for i, p in enumerate(v["pages"])],
            "extra page": lambda v: v["pages"].append({**v["pages"][1], "ordinal": 4}),
        }
        for name, mutate in cases.items():
            with self.subTest(name):
                value = self.two_series()
                mutate(value)
                with self.assertRaises(ranker_duck.MarketScopeError):
                    self.load(value)

    def pinned(self) -> dict:
        """The same two series read by id (`market-scope --series`) instead of the catalog listing."""
        value = self.two_series()
        listing, chains = value["pages"][0], value["pages"][1:]
        reads = [{**listing, "ordinal": i, "series_id": s["id"], "url": f"https://gamma/series/{s['id']}", "rows": 1}
                 for i, s in enumerate(value["series"])]
        value["pages"] = reads + [{**page, "ordinal": len(reads) + i} for i, page in enumerate(chains)]
        return value

    def test_pinned_series_reads_replace_the_listing(self):
        ids, _ = self.load(self.pinned())
        self.assertEqual(ids, frozenset({"0xa", "0xb"}))
        cases = {
            "read names another series": lambda v: v["pages"][0].update(series_id="11"),
            "read url": lambda v: v["pages"][1].update(url="https://gamma/series/2"),
            "read rows": lambda v: v["pages"][0].update(rows=2),
            "a read missing": lambda v: v["pages"].pop(1) and [p.update(ordinal=i) for i, p in enumerate(v["pages"])],
            "read with a cursor": lambda v: v["pages"][0].update(returned_next_cursor="c"),
            "listing mixed with reads": lambda v: v["pages"][1].update(series_id=None),
        }
        for name, mutate in cases.items():
            with self.subTest(name):
                value = self.pinned()
                mutate(value)
                with self.assertRaises(ranker_duck.MarketScopeError):
                    self.load(value)

    def test_recorded_exclusions_validate_in_both_modes(self):
        """#871: `excluded_series` names test or slugless series the scope never read or walked; #892:
        `excluded_events` names events of kept series whose own slug kept their markets out. The reader ignores both,
        returns only the kept ids, and an excluded pinned series has no by-id read."""
        excluded = [{"id": "14", "slug": None, "reason": "no_slug"},
                    {"id": "13005", "slug": "polyv2-soak-btc-up-or-down-15m", "reason": "test_series"}]
        events = [{"series_id": "2", "event_id": "1183821", "slug": "polyv2zec-updown-15m-1791927000",
                   "reason": "test_event", "condition_ids": ["0xc"]},
                  {"series_id": "2", "event_id": "7", "slug": None, "reason": "no_slug", "condition_ids": ["0xd"]}]
        for mode, value in (("listing", self.two_series()), ("pinned", self.pinned())):
            with self.subTest(mode=mode):
                value["excluded_series"] = excluded
                value["excluded_events"] = events
                ids, summary = self.load(value)
                self.assertEqual(ids, frozenset({"0xa", "0xb"}))
                self.assertEqual(summary["count"], 2)
                self.assertNotIn("13005", {page["series_id"] for page in value["pages"]})

    def test_known_recurrence_lists_are_accepted(self):
        for recurrence in ("15m", "5m", "15m,5m"):
            with self.subTest(recurrence=recurrence):
                value = self.two_series()
                value["recurrence"] = recurrence
                ids, summary = self.load(value)
                self.assertEqual(ids, frozenset({"0xa", "0xb"}))
                self.assertEqual(summary["recurrence"], recurrence)

    def test_invalid_recurrence_lists_are_refused(self):
        for recurrence in ("", ",", "15m,", ",5m", "15m,hourly", "15m,15m", None, []):
            with self.subTest(recurrence=recurrence):
                value = self.two_series()
                value["recurrence"] = recurrence
                with self.assertRaises(ranker_duck.MarketScopeError):
                    self.load(value)

    def test_coverage_needs_a_day_of_floor_and_a_later_acquisition(self):
        summary = {"end_date_min_unix": 1_000, "completed_at_unix": 5_000}
        ranker_duck.require_scope_coverage(summary, 1_000 + 86_400, 5_000)
        for first, last in ((1_000 + 86_399, 5_000), (1_000 + 86_400, 5_001)):
            with self.subTest(first=first, last=last), self.assertRaises(ranker_duck.MarketScopeError):
                ranker_duck.require_scope_coverage(summary, first, last)

if __name__ == "__main__":
    unittest.main(verbosity=2)
