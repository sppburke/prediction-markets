#!/usr/bin/env python3
"""Read-only evidence for the post-install Polymarket V2 paper-copy check."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from http.client import HTTPException
import json
from pathlib import Path
import re
import sqlite3
import statistics
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen


COHORT_SIZE = 30
COHORT_SECONDS = 72 * 3600
FRESHNESS_SECONDS = 90
CLOCK_RETRY_SECONDS = 7 * 86400  # Match the service's source retention buffer.
ANCHOR_SECONDS = 90 * 60
GAMMA_BATCH_SIZE = 50
GAMMA_BATCH_LIMIT = 500
PAGE_LIMIT = 1000
TYPES = ("TRADE", "SPLIT", "MERGE", "REDEEM", "CONVERSION")
LATE_CAUSES = {
    "anchor_covered_late",
    "late_group_after_bucket_commit",
    "reanchor_required_late_group",
    "revised_applied_aggregate",
}
GAMMA = "https://gamma-api.polymarket.com/markets"
ACTIVITY = "https://data-api.polymarket.com/v2/activity"


def unix_ms():
    return time.time_ns() // 1_000_000


def candidate_sql(readiness):
    return f"""SELECT json_build_object(
    'readiness_second', {readiness},
    'read_at_unix_us', (extract(epoch FROM statement_timestamp()) * 1000000)::bigint,
    'rows', coalesce(json_agg(f ORDER BY f.prepared_seq), '[]'::json)
)
FROM (
    SELECT source_trade_id, market_id AS condition_id, entry_unix, prepared_seq,
           (extract(epoch FROM inserted_at) * 1000000)::bigint AS inserted_at_us
    FROM public.paper_fills
    WHERE entry_unix >= {readiness}
      AND inserted_at < to_timestamp({readiness + COHORT_SECONDS})
) AS f;"""


def candidate_rows(read):
    readiness = read["readiness_second"]
    deadline_us = (readiness + COHORT_SECONDS) * 1_000_000
    rows = [
        {key: row[key] for key in (
            "source_trade_id", "condition_id", "entry_unix", "prepared_seq", "inserted_at_us"
        )}
        for row in read["rows"]
        if row["entry_unix"] >= readiness and row["inserted_at_us"] < deadline_us
    ]
    if any(type(row["prepared_seq"]) is not int for row in rows):
        raise ValueError("candidate read has an unorderable prepared_seq")
    if len({row["prepared_seq"] for row in rows}) != len(rows):
        raise ValueError("candidate read has duplicate prepared_seq values")
    if any(not row["source_trade_id"] or not row["condition_id"] for row in rows):
        raise ValueError("candidate read is missing an identity")
    return sorted(rows, key=lambda row: row["prepared_seq"])


def public_json(endpoint, params):
    time.sleep(0.5 if endpoint == GAMMA else 0.05)
    request = Request(endpoint + "?" + urlencode(params, doseq=True), headers={
        "User-Agent": "prediction-edge/1.0", "Accept": "application/json",
    })
    try:
        with urlopen(request, timeout=30) as response:
            return json.load(response)
    except HTTPException as error:
        raise OSError("public HTTP read failed") from error


def gamma_pages(conditions, closed, fetch):
    for start in range(0, len(conditions), GAMMA_BATCH_SIZE):
        params = {"condition_ids": conditions[start:start + GAMMA_BATCH_SIZE],
                  "limit": GAMMA_BATCH_LIMIT}
        if closed:
            params["closed"] = "true"
        try:
            response = fetch(GAMMA, params)
            if not isinstance(response, list) or any(not isinstance(row, dict) for row in response):
                raise ValueError("invalid Gamma page")
        except (OSError, ValueError):
            yield dict(params, rows=None)
            continue
        # Retain the classification evidence without unrelated market fields.
        rows = [
            {key: row[key] for key in ("conditionId", "version") if key in row}
            for row in response
        ]
        yield dict(params, rows=rows)


def lookup_gamma(read, fetch):
    conditions = sorted({row["condition_id"] for row in candidate_rows(read)})
    opened = list(gamma_pages(conditions, False, fetch))
    misses = sorted(
        condition for page in opened if page["rows"] is not None
        for condition in set(page["condition_ids"]) - {
            row["conditionId"] for row in page["rows"] if isinstance(row.get("conditionId"), str)
        }
    )
    return {
        "candidate_read_at_unix_us": read["read_at_unix_us"],
        "open": opened,
        "closed": list(gamma_pages(misses, True, fetch)),
    }


def select_cohort(read, gamma, invocation):
    if read["read_at_unix_us"] != gamma["candidate_read_at_unix_us"]:
        raise ValueError("Gamma evidence belongs to a different candidate read")
    readiness = read["readiness_second"]
    deadline = readiness + COHORT_SECONDS
    result = {
        "invocation_id": invocation,
        "readiness_second": readiness,
        "deadline": deadline,
        "clock_retry_deadline": readiness + CLOCK_RETRY_SECONDS,
        "candidate_read_at_unix_us": read["read_at_unix_us"],
    }
    versions = defaultdict(set)
    for page in gamma["open"] + gamma["closed"]:
        for row in page["rows"] or []:
            condition = row.get("conditionId")
            if isinstance(condition, str) and condition in page["condition_ids"]:
                version = row.get("version")
                versions[condition].add(version if isinstance(version, str) else None)

    fills = []
    unresolved = set()
    for row in candidate_rows(read):
        condition = row["condition_id"]
        if versions[condition] == {"v2"}:
            fills.append(row)
            if len(fills) == COHORT_SIZE:
                break
        elif versions[condition] != {"v1"}:
            unresolved.add(condition)
    if unresolved:
        return dict(result, selection="pending_version", unresolved_conditions=sorted(unresolved))

    short = len(fills) < COHORT_SIZE
    freeze_after_us = deadline * 1_000_000 if short else fills[-1]["inserted_at_us"]
    freeze_after_us += FRESHNESS_SECONDS * 1_000_000
    if read["read_at_unix_us"] < freeze_after_us:
        return dict(result, selection="open", next_candidate_read_unix_us=freeze_after_us)

    end = deadline if short else fills[-1]["inserted_at_us"] // 1_000_000 + 1
    if end <= readiness:
        raise ValueError("candidate read yields an invalid source-second window")
    return dict(result, selection="frozen", short=short, window=[readiness, end], fills=fills)


# Seek to the next historical wallet through the same index used for the range
# read. Watchlist, cursor and anchor tables cannot enumerate the gate population.
GROUPS_SQL = """
WITH RECURSIVE wallets(wallet_hex) AS (
    SELECT min(wallet_hex) FROM activity_groups
    UNION ALL
    SELECT (SELECT min(wallet_hex) FROM activity_groups WHERE wallet_hex > wallets.wallet_hex)
    FROM wallets WHERE wallet_hex IS NOT NULL
)
SELECT g.wallet_hex, g.source_trade_id, g.transaction_hash, g.source_epoch,
       g.activity_type, g.disposition
FROM wallets CROSS JOIN activity_groups AS g
    INDEXED BY idx_activity_groups_wallet_epoch_trade
WHERE g.wallet_hex = wallets.wallet_hex AND g.source_epoch >= ? AND g.source_epoch < ?
ORDER BY g.wallet_hex, g.source_epoch, g.source_trade_id
"""


def terminal_clock(document):
    try:
        clocks = json.loads(document)["clocks"]
        matching = [clock["unix_millis"] for clock in clocks
                    if clock["purpose"] == "terminal_transition"]
    except (KeyError, TypeError, ValueError):
        return None
    return matching[0] if len(matching) == 1 and type(matching[0]) is int else None


def read_clocks(conn, ids):
    clocks = {}
    for source_id in ids:
        row = conn.execute("""
            SELECT post_commit_inputs_json FROM decision_pending
            WHERE source_trade_id = ? AND state = 'terminal' AND terminal_disposition = 'fill'
        """, (source_id,)).fetchone()
        clocks[source_id] = terminal_clock(row[0]) if row else None
    return clocks


def capture(database, ids, window=None, *, now=unix_ms):
    if len(ids) > COHORT_SIZE or len(set(ids)) != len(ids):
        raise ValueError("snapshot requires distinct frozen source_trade_ids")
    if window:
        lo, hi = window
        if not 0 < lo < hi <= lo + COHORT_SECONDS:
            raise ValueError("invalid snapshot window")
        if now() < (hi + FRESHNESS_SECONDS) * 1000:
            raise ValueError("snapshot requires the post-window freshness wait")

    with closing(sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro",
                                 uri=True, isolation_level=None)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA temp_store = MEMORY")
        conn.execute("BEGIN")
        # A deferred BEGIN does not pin a view until the first database read.
        conn.execute("SELECT name FROM sqlite_schema LIMIT 1").fetchone()
        cutoff = now()
        result = {"read_at_unix_ms": cutoff, "clocks": read_clocks(conn, ids)}
        if window:
            def rows(sql, *args):
                return [dict(row) for row in conn.execute(sql, args)]

            result.update(
                window=list(window),
                groups=rows(GROUPS_SQL, lo, hi),
                drops=rows("""
                    SELECT d.wallet_hex, d.scope_kind, d.scope_id, d.cause, d.source_trade_id,
                           d.dropped_at_epoch, d.recorded_at_unix, g.activity_type AS trigger_type,
                           CASE WHEN json_valid(g.proof_json)
                                THEN json_extract(g.proof_json, '$.effect.side') END AS trigger_side
                    FROM wallet_scope_drops AS d
                    LEFT JOIN activity_groups AS g ON g.source_trade_id = d.source_trade_id
                    WHERE d.dropped_at_epoch >= ? AND d.dropped_at_epoch < ?
                      AND d.recorded_at_unix <= ?
                    ORDER BY d.wallet_hex, d.scope_kind, d.scope_id
                """, lo, hi, cutoff // 1000),
                refusals=rows("""
                    SELECT source_trade_id, recorded_at_unix, age_secs, provenance, reason
                    FROM no_copy_dispositions
                    WHERE reason = 'stale_fallback_past_copy_budget'
                      AND recorded_at_unix >= ? AND recorded_at_unix < ?
                    ORDER BY recorded_at_unix, source_trade_id
                """, lo, hi),
                anchors=rows("""
                    SELECT wallet_hex, anchor_seq, anchored_at_unix FROM position_anchors
                    WHERE anchored_at_unix >= ? AND anchored_at_unix < ?
                    ORDER BY wallet_hex, anchor_seq
                """, lo - ANCHOR_SECONDS, hi + ANCHOR_SECONDS),
            )
        conn.execute("COMMIT")
    return result


def drop_gate(snapshot):
    candidate_count = sum(group["disposition"] == "decision_pending"
                          for group in snapshot["groups"])
    qualifying = [
        {key: drop[key] for key in ("wallet_hex", "scope_kind", "scope_id", "source_trade_id")}
        for drop in snapshot["drops"]
        if drop["cause"] in LATE_CAUSES
        and drop["trigger_type"] == "TRADE" and drop["trigger_side"] == "Buy"
    ]
    return {
        "candidate_count": candidate_count,
        "qualifying_drop_ids": qualifying,
        "return_to_30s": len(qualifying) >= 4 and len(qualifying) * 20 > candidate_count,
    }


def frozen_ids(cohort):
    return list(dict.fromkeys(row["source_trade_id"] for row in cohort["fills"]))


def latency_gate(cohort, snapshot, supplements, now):
    fills = cohort["fills"]
    ids = frozen_ids(cohort)
    entry_ms = {}
    for row in fills:
        source_id = row["source_trade_id"]
        entry_ms[source_id] = max(entry_ms.get(source_id, 0), row["entry_unix"] * 1000)

    clocks = {}
    deadline_ms = cohort["clock_retry_deadline"] * 1000
    unresolved = ids
    previous_read = 0
    final_read = False
    for index, read in enumerate([snapshot, *supplements]):
        cutoff = read["read_at_unix_ms"]
        if cutoff < previous_read or cutoff > now or set(read["clocks"]) != set(unresolved):
            raise ValueError("clock evidence is out of order or names different source_trade_ids")
        if index and (not unresolved or final_read):
            raise ValueError("a supplemental read follows completed clock verification")
        for source_id, clock in read["clocks"].items():
            if type(clock) is int and entry_ms[source_id] <= clock <= cutoff:
                clocks[source_id] = clock
        unresolved = [source_id for source_id in ids if source_id not in clocks]
        previous_read = cutoff
        final_read = index > 0 and cutoff >= deadline_ms

    result = {"unresolved_source_trade_ids": unresolved, "final_clock_read_saved": final_read}
    after_deadline = [source_id for source_id, clock in clocks.items() if clock > deadline_ms]
    if unresolved or not fills:
        if final_read:
            return dict(result, status="unproven", clocks_after_deadline=after_deadline)
        retry = ("final" if now >= deadline_ms else "after_recovery") if unresolved else None
        return dict(result, status="pending", clock_retry=retry)

    spans_ms = [clocks[row["source_trade_id"]] - row["entry_unix"] * 1000 for row in fills]
    median = statistics.median(spans_ms) / 1000
    p90 = (statistics.quantiles(spans_ms, n=10, method="inclusive")[-1] / 1000
           if len(spans_ms) > 1 else median)
    status = ("unproven" if after_deadline else
              "pass" if median <= 8 and p90 <= 12 else "fail")
    return dict(result, status=status, median_seconds=median, p90_seconds=p90,
                clocks_after_deadline=after_deadline)


def gate_report(cohort, snapshot, supplements, now):
    if cohort["selection"] != "frozen" or snapshot["window"] != cohort["window"]:
        raise ValueError("snapshot does not match a frozen cohort")
    if snapshot["read_at_unix_ms"] < (cohort["window"][1] + FRESHNESS_SECONDS) * 1000:
        raise ValueError("snapshot predates the post-window freshness wait")
    latency = latency_gate(cohort, snapshot, supplements, now)
    drops = drop_gate(snapshot)
    revert = latency["status"] in ("fail", "unproven") or drops["return_to_30s"]
    return {
        "invocation_id": cohort["invocation_id"],
        "window": cohort["window"],
        "clock_retry_deadline": cohort["clock_retry_deadline"],
        "snapshot_read_at_unix_ms": snapshot["read_at_unix_ms"],
        "cohort_size": len(cohort["fills"]),
        "short": cohort["short"],
        "latency": latency,
        "late_drops": drops,
        "stale_fallback_refusals": snapshot["refusals"],
        "return_to_30s": revert,
        "verification": ("return_to_30s" if revert else
                         "pending" if cohort["short"] or latency["status"] == "pending" else "pass"),
    }


def anchor_brackets(snapshot):
    lo, hi = snapshot["window"]
    anchors = sorted(snapshot["anchors"], key=lambda row: (row["wallet_hex"], row["anchor_seq"]))
    for left, right in zip(anchors, anchors[1:]):
        if left["wallet_hex"] != right["wallet_hex"] or right["anchor_seq"] != left["anchor_seq"] + 1:
            continue
        start, end = left["anchored_at_unix"], right["anchored_at_unix"]
        if end - start <= ANCHOR_SECONDS and max(start, lo) < min(end, hi):
            yield left["wallet_hex"], max(start, lo), min(end, hi)


def activity_page(page, wallet, lo, hi):
    pagination = page["pagination"]
    source_rows = page["data"]
    cursor = pagination["next_cursor"]
    limit, offset, has_more = (pagination[key] for key in ("limit", "offset", "has_more"))
    if (type(limit) is not int or not 0 <= limit <= PAGE_LIMIT
            or type(offset) is not int or not 0 <= offset < 2**32
            or type(has_more) is not bool or has_more != (cursor is not None)
            or (cursor is not None and (not isinstance(cursor, str) or not cursor))
            or not isinstance(source_rows, list) or len(source_rows) > limit):
        raise ValueError("invalid V2 pagination")

    rows = []
    for row in source_rows:
        row_wallet = row.get("proxy_wallet", row.get("proxyWallet")).lower()
        tx = row.get("transaction_hash", row.get("transactionHash")).lower()
        kind = row["type"]
        at = row["timestamp"]
        if isinstance(at, str) and re.fullmatch(r"[0-9]+", at):
            at = int(at)
        if row_wallet != wallet or not tx or kind not in TYPES or type(at) is not int or not lo <= at < hi:
            raise ValueError("invalid V2 activity row identity or bounds")
        rows.append({"transaction_hash": tx, "source_epoch": at, "activity_type": kind})
    return {"pagination": {"limit": limit, "offset": offset,
                           "has_more": has_more, "next_cursor": cursor}, "rows": rows}


def activity_walk(wallet, lo, hi, fetch):
    fixed = {"user": wallet, "type": ",".join(TYPES), "start": lo, "end": hi - 1,
             "sort_direction": "DESC"}
    params = dict(fixed, limit=PAGE_LIMIT)
    pages = []
    seen = set()
    while True:
        try:
            response = fetch(ACTIVITY, params)
        except (OSError, ValueError):
            return pages, "request_failed"
        try:
            page = activity_page(response, wallet, lo, hi)
        except (AttributeError, KeyError, TypeError, ValueError):
            return pages, "invalid_page"
        pages.append(page)
        cursor = page["pagination"]["next_cursor"]
        if cursor is None:
            return pages, None
        if cursor in seen:
            return pages, "repeated_cursor"
        seen.add(cursor)
        params = dict(fixed, cursor=cursor)


def presence_report(snapshot, fetch):
    groups = defaultdict(list)
    for group in snapshot["groups"]:
        if group["activity_type"] in TYPES:
            groups[group["wallet_hex"].lower()].append(group)
    covered = defaultdict(Counter)
    walks = []
    for wallet, lo, hi in anchor_brackets(snapshot):
        wallet = wallet.lower()
        pages, incomplete = activity_walk(wallet, lo, hi, fetch)
        walk = {"wallet_hex": wallet, "bounds": [lo, hi], "pages": pages}
        walks.append(walk)
        if incomplete:
            walk["incomplete"] = incomplete
            continue
        public = [row["transaction_hash"] for page in pages for row in page["rows"]]
        recorded = [row["transaction_hash"].lower() for row in groups[wallet]
                    if lo <= row["source_epoch"] < hi]
        covered[wallet].update(public_rows=len(public), recorded_rows=len(recorded))
        walk["unmatched_public_transactions"] = sorted(set(public) - set(recorded))
        walk["unmatched_recorded_transactions"] = sorted(set(recorded) - set(public))
    return {"window": snapshot["window"], "snapshot_read_at_unix_ms": snapshot["read_at_unix_ms"],
            "covered_wallets": dict(covered), "walks": walks}


def load(path):
    with open(path, encoding="utf-8") as source:
        return json.load(source)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    stages = parser.add_subparsers(dest="stage", required=True)
    stages.add_parser("sql").add_argument("readiness", type=int)
    stages.add_parser("gamma").add_argument("candidates")
    freeze = stages.add_parser("freeze")
    freeze.add_argument("invocation")
    freeze.add_argument("candidates")
    freeze.add_argument("gamma")
    snapshot = stages.add_parser("snapshot")
    snapshot.add_argument("database")
    snapshot.add_argument("lo", type=int)
    snapshot.add_argument("hi", type=int)
    snapshot.add_argument("ids", nargs="*")
    clocks = stages.add_parser("clocks")
    clocks.add_argument("database")
    clocks.add_argument("ids", nargs="+")
    report = stages.add_parser("report")
    report.add_argument("cohort")
    report.add_argument("snapshot")
    report.add_argument("supplements", nargs="*")
    stages.add_parser("presence").add_argument("snapshot")
    args = parser.parse_args()
    try:
        if args.stage == "sql":
            print(candidate_sql(args.readiness))
            return
        if args.stage == "gamma":
            result = lookup_gamma(load(args.candidates), public_json)
        elif args.stage == "freeze":
            if not re.fullmatch(r"[0-9a-f]{32}", args.invocation):
                parser.error("expected a systemd invocation ID")
            result = select_cohort(load(args.candidates), load(args.gamma), args.invocation)
        elif args.stage == "snapshot":
            result = capture(args.database, args.ids, (args.lo, args.hi))
        elif args.stage == "clocks":
            result = capture(args.database, args.ids)
        elif args.stage == "report":
            result = gate_report(load(args.cohort), load(args.snapshot),
                                 [load(path) for path in args.supplements], unix_ms())
        else:
            result = presence_report(load(args.snapshot), public_json)
    except (KeyError, TypeError, OSError, sqlite3.Error, ValueError) as error:
        parser.exit(1, f"{args.stage}: {error}\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
