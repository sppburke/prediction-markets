#!/usr/bin/env python3
"""Read-only daily missed-copy audit (Python 3.12+). All times are leader times unless noted."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import ctypes
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import http.client
import io
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import struct
import subprocess
import sys
import tempfile
import time as clock
import urllib.error
import urllib.parse
import urllib.request
import zlib
from zoneinfo import ZoneInfo

# docs/_GLOSSARY.md watchdog_missed_copies
CT = ZoneInfo("America/Chicago")
AUDIT_SLOT = time(8, 7)
FIRST_EXPECTED_DAY = date(2026, 12, 10)
LOOK_BACK_SECONDS = 3600
MAX_LOG = 128 * 1024 * 1024
UTC = timezone.utc
SOURCE = "durable paper.log (first QualificationStarted + MembershipChanged)"
NO_SERIES = "none (no series)"
HOME = Path.home()
CONF = HOME / ".config/pe-watchdog/watchdog.env"
REPORT_DIR = HOME / ".local/state/pe-watchdog/missed-copies"
# Same SSH and Supabase conventions as pe_watchdog.py; installed independently.
SSH_OPTIONS = ("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
               "-o", "StrictHostKeyChecking=yes")
SSH = [*SSH_OPTIONS, "-i", str(HOME / ".ssh/id_personal"), "sean@82.22.32.225"]
ACTIVATION_PATH = "/home/sean/pe-activation.json"
FINANCIAL_ERA_PATH = "/home/sean/pe-financial-era.json"
REST_PAGE_LIMIT = 1000
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36"
# The production paper_generation replay explicitly retains the FIRST Start across
# financial resets. Its historical repair at sequence 28 is hash-pinned in
# crates/service/src/paper_recovery.rs::HISTORICAL_MEMBERSHIP_PIN. It is not
# an audit-period membership constant. Never apply it to a different frame.
PIN_ACTIVATION = "act-557-62ed205-2"
PIN_HASH = "d76e36115b72ef6b842c425f8bb082522a65ea85c0187a0d8d8c2591a6ea2b5b"
PIN_PAYLOAD = "f472fd1aabb73cabc61f3f2baabf1d559a07165b115d05391b06dd20b7e228db"
PIN_WALLETS = frozenset((
    "0x3925c4477052d34dc440068286ae693b728242fc",
    "0x803a112b5eb1404eea463b26a2318cfcb3b9219e",
    "0xb26dfe6953c9814f03b7f16ac4c717305b4673f7",
    "0xf25de1a7357bbe92adf84ea58eff101375789d7a",
    "0x27f738fe203827445690339104aae35b20bc44b0",
    "0x40604cb1f958c03bea0b18aa43e4cb0d62f33ec3",
))
# Only return the identity fields and era file identity, not the full manifests.
REMOTE_ACTIVATION = """
import json, os, sys
def fields(path, names, include_stat=False):
    with open(path) as f:
        manifest = json.load(f)
        if not isinstance(manifest, dict):
            return None
        result = {k: manifest[k] for k in names if k in manifest}
        if include_stat:
            stat = os.fstat(f.fileno())
            result.update(st_ino=stat.st_ino, st_ctime_ns=stat.st_ctime_ns)
        return result
print(json.dumps({
    'activation': fields(sys.argv[1], ('state', 'generation_dir', 'activation_id')),
    'financial_era': fields(sys.argv[2], ('state', 'activation_id', 'generation_activation_id'), include_stat=True),
}))
"""
# Bounded immutable prefix read of the small paper event log, NOT paper_state.db
# or source_events.log. A partial frame at the snapshot boundary fails closed.
REMOTE_LOG = """
import os, sys
with open(sys.argv[1], 'rb') as f:
    remaining = os.fstat(f.fileno()).st_size
    if remaining > int(sys.argv[2]):
        raise RuntimeError('paper log exceeds audit bound')
    while remaining:
        block = f.read(min(remaining, 65536))
        if not block:
            raise RuntimeError('short paper log read')
        sys.stdout.buffer.write(block)
        remaining -= len(block)
"""

# Two bounded reads per wallet cover activity groups and independently recorded decisions.
# No time scan of no_copy_dispositions. No transaction is held across wallets.
REMOTE_LEDGER = """
import json, sqlite3, sys
from pathlib import Path
start, end = map(int, sys.argv[2:4])
wallets = sys.argv[4].split(',')
c = sqlite3.connect(Path(sys.argv[1]).as_uri() + '?mode=ro',
                    uri=True, timeout=5, isolation_level=None)
c.execute('PRAGMA query_only=1')
for w in wallets:
    rows = c.execute('''
SELECT a.source_trade_id, a.transaction_hash, a.source_epoch,
       a.activity_type, a.disposition, a.proof_json,
       g.market_id, g.result, n.reason,
       d.state, d.terminal_disposition, d.post_commit_inputs_json,
       d.frozen_inputs_json
FROM activity_groups a
LEFT JOIN entry_gate_results g USING(source_trade_id)
LEFT JOIN no_copy_dispositions n USING(source_trade_id)
LEFT JOIN decision_pending d USING(source_trade_id)
WHERE a.wallet_hex=? AND a.source_epoch>=? AND a.source_epoch<?
''', (w,start,end)).fetchall()
    out = []
    for stid,tx,epoch,typ,disp,proof,market,gate,nocopy,state,terminal,post,frozen in rows:
        effect = json.loads(proof).get('effect') or {}
        f = json.loads(frozen) if frozen else {}
        p = json.loads(post) if post else {}
        out.append(dict(wallet=w, stid=stid, tx=tx, epoch=epoch, type=typ,
                        disposition=disp, market=market or f.get('market_id') or effect.get('market'),
                        side=f.get('side') or effect.get('side'), gate=gate, no_copy=nocopy,
                        state=state, terminal=terminal, reason=(p.get('terminal') or {}).get('reason')))
    # Check decision rows independently, using the wallet index, so absence of
    # an activity-group join cannot turn an actual decision into a miss.
    known = {r['stid'] for r in out}
    for stid,epoch,state,terminal,post,frozen in c.execute('''
SELECT source_trade_id,source_epoch,state,terminal_disposition,post_commit_inputs_json,frozen_inputs_json
FROM decision_pending WHERE wallet_hex=? AND source_epoch>=? AND source_epoch<?
''',(w,start,end)).fetchall():
        if stid in known:
            continue
        f=json.loads(frozen)
        p=json.loads(post)
        out.append(dict(wallet=w,stid=stid,tx=f.get('transaction_hash'),epoch=epoch,
                        type='TRADE',disposition='decision_only',market=f.get('market_id'),
                        side=f.get('side'),gate=None,no_copy=None,state=state,
                        terminal=terminal,reason=(p.get('terminal') or {}).get('reason')))
    print(json.dumps([w,out],separators=(',',':')))
c.close()
"""


class AuditError(Exception):
    """Safe error text, never raw subprocess output, URLs with credentials, or env."""


def day_bounds(day):
    return tuple(int(datetime.combine(d, time.min, CT).timestamp())
                 for d in (day, day + timedelta(days=1)))


def audit_day(now):
    local = now.astimezone(CT)
    slot_day = local.date() - timedelta(days=local.time() < AUDIT_SLOT)
    return slot_day - timedelta(days=1)


def ct(ts):
    return datetime.fromtimestamp(ts, CT).strftime("%Y-%m-%d %H:%M:%S.%f %Z").replace(".000000", "")


def unix(value):
    d = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if d.tzinfo is None:
        raise AuditError("timestamp missing zone")
    return d.timestamp()


def address(value):
    if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-fA-F]{40}", value):
        raise AuditError("invalid wallet identity")
    return value.lower()


def condition(value):
    if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-fA-F]{64}", value):
        raise AuditError("invalid condition identity")
    return value.lower()


def command(args, name, data=None, timeout=120):
    try:
        p = subprocess.run(args, input=data, capture_output=True, timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise AuditError(f"{name}: could not run or timed out; output suppressed") from None
    if p.returncode:
        raise AuditError(f"{name}: failed (exit {p.returncode}); output suppressed")
    return p.stdout


def json_lines(raw, name):
    try:
        return [json.loads(line) for line in raw.splitlines() if line.strip()]
    except (ValueError, UnicodeError, RecursionError):
        raise AuditError(f"{name}: malformed response; output suppressed") from None


def read_config():
    try:
        conf = dict(line.split("=", 1) for line in CONF.read_text().splitlines() if "=" in line)
        if not conf["PE_SUPABASE_URL"] or not conf["PE_SUPABASE_ANON_KEY"]:
            raise ValueError("empty setting")
        return conf
    except (OSError, ValueError, KeyError):
        raise AuditError("watchdog Supabase configuration unavailable or invalid") from None


def rest_page(conf, table, params):
    # Never expose response bodies, request URLs or credentials in errors.
    try:
        key = conf["PE_SUPABASE_ANON_KEY"]
        url = conf["PE_SUPABASE_URL"].rstrip("/") + "/rest/v1/" + table
        req = urllib.request.Request(url + "?" + urllib.parse.urlencode(params),
                                     headers={"apikey": key, "Authorization": f"Bearer {key}"})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=10) as response:
            if response.status != 200:
                raise AuditError(f"{table}: REST HTTP {response.status}")
            return json.load(response)
    except urllib.error.HTTPError as e:
        raise AuditError(f"{table}: REST HTTP {e.code}") from None
    except (OSError, ValueError, http.client.HTTPException, RecursionError):
        raise AuditError(f"{table}: REST read failed or malformed response; output suppressed") from None


def rest_rows(conf, table, select, unique_key, **filters):
    """The server may cap pages below limit. Only an empty page proves the end."""
    rows, keys = [], set()
    while True:
        page = rest_page(conf, table, dict(select=select, order=unique_key + ".asc",
                                          limit=REST_PAGE_LIMIT, offset=len(rows), **filters))
        if not isinstance(page, list) or len(page) > REST_PAGE_LIMIT:
            raise AuditError(f"{table}: malformed REST page")
        if not page:
            return rows
        for row in page:
            if not isinstance(row, dict) or not all(k in row for k in select.split(",")):
                raise AuditError(f"{table}: malformed REST row")
            key = row[unique_key]
            if not isinstance(key, str) or not key:
                raise AuditError(f"{table}: malformed REST unique key")
            # Do not impose Python's string collation on Postgres; a repeated key
            # anywhere in the ordered walk proves non-progress or unstable paging.
            if key in keys:
                raise AuditError(f"{table}: REST pagination made no progress (repeated key)")
            keys.add(key)
        rows.extend(page)


def current_watchlist(conf):
    rows = rest_rows(conf, "service_watchlist", "wallet_hex", "wallet_hex")
    result = {address(r["wallet_hex"]) for r in rows}
    if len(result) != len(rows):
        raise AuditError("duplicate service_watchlist wallet")
    return result


@dataclass(frozen=True)
class Activation:
    generation_dir: str
    activation_id: str
    era_id: str
    era_inode: int
    era_ctime_ns: int


def read_activation():
    args = shlex.join(["python3", "-", ACTIVATION_PATH, FINANCIAL_ERA_PATH])
    raw = command(SSH + [args], "activation and financial-era manifests", REMOTE_ACTIVATION.encode())
    try:
        manifests = json.loads(raw)
    except (ValueError, RecursionError):
        raise AuditError("malformed activation manifest or financial-era manifest response") from None
    manifest = manifests.get("activation") if isinstance(manifests, dict) else None
    if not isinstance(manifest, dict) or manifest.get("state") != "verified":
        raise AuditError("activation manifest not verified")
    directory, identity = manifest.get("generation_dir"), manifest.get("activation_id")
    if (not isinstance(directory, str) or not PurePosixPath(directory).is_absolute()
            or "\x00" in directory or not isinstance(identity, str)
            or not re.fullmatch(r"[A-Za-z0-9._-]+", identity)):
        raise AuditError("activation manifest missing valid generation identity")
    era = manifests.get("financial_era")
    if not isinstance(era, dict) or era.get("state") != "verified":
        raise AuditError("financial-era manifest not verified")
    if era.get("generation_activation_id", era.get("activation_id")) != identity:
        raise AuditError("financial-era manifest generation_activation_id does not match active generation")
    era_id = era.get("activation_id")
    if not isinstance(era_id, str) or not re.fullmatch(r"[A-Za-z0-9._-]+", era_id):
        raise AuditError("financial-era manifest missing valid activation_id")
    inode, ctime_ns = era.get("st_ino"), era.get("st_ctime_ns")
    if type(inode) is not int or type(ctime_ns) is not int:
        raise AuditError("financial-era manifest missing valid file identity")
    return Activation(directory, identity, era_id, inode, ctime_ns)


def paper_records(raw):
    """Decode CRC-protected EDGE v1 frames on the workstation, not the live VPS."""
    if len(raw) > MAX_LOG or not raw.startswith(b"EDGE\x01"):
        raise AuditError("paper.log header or size invalid")
    try:
        z = ctypes.CDLL("libzstd.so.1")
    except OSError:
        raise AuditError("paper.log decoder: workstation libzstd.so.1 unavailable") from None
    z.ZSTD_decompressBound.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    z.ZSTD_decompressBound.restype = ctypes.c_ulonglong
    z.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
    z.ZSTD_decompress.restype = ctypes.c_size_t
    z.ZSTD_isError.argtypes = [ctypes.c_size_t]
    z.ZSTD_isError.restype = ctypes.c_uint
    f = io.BytesIO(raw)
    f.seek(5)
    records, seq, previous = [], 0, "0" * 64
    while f.tell() < len(raw):
        header = f.read(4)
        if len(header) != 4:
            raise AuditError("paper.log truncated frame length")
        size = struct.unpack("<I", header)[0]
        if not 0 < size <= 64 * 1024 * 1024:
            raise AuditError("paper.log invalid frame length")
        block, crc = f.read(size), f.read(4)
        if len(block) != size or len(crc) != 4 or zlib.crc32(block) != struct.unpack("<I", crc)[0]:
            raise AuditError("paper.log truncated frame or CRC mismatch")
        bound = z.ZSTD_decompressBound(block, size)
        if not 0 < bound <= 128 * 1024 * 1024:
            raise AuditError("paper.log decompressed frame exceeds audit bound")
        buf = ctypes.create_string_buffer(bound)
        n = z.ZSTD_decompress(buf, bound, block, size)
        if z.ZSTD_isError(n):
            raise AuditError("paper.log decompression failed")
        envelope = json.loads(buf[:n])
        if envelope["seq"] != seq or envelope["prev_hash"] != previous:
            raise AuditError("paper.log sequence/predecessor discontinuity")
        previous = envelope["this_hash"]
        stamp = unix(envelope["received_at"])
        seq += 1
        payload = json.loads(bytes(envelope["payload"]))
        if isinstance(payload, dict) and payload.get("record") in ("qualification_started", "membership_changed"):
            # Keep just the membership projection; Start also contains bulky
            # immutable admission proofs which this check never needs.
            fields = ("record", "membership", "activation_id", "added", "removed",
                      "reason", "capacity", "ranking_batch_id")
            records.append((envelope["seq"], stamp, previous, envelope["raw_payload_hash"],
                            {k: payload[k] for k in fields if k in payload}))
    if not seq:
        raise AuditError("paper.log empty")
    return records, seq - 1, stamp


@dataclass(frozen=True)
class Change:
    ts: float
    added: frozenset
    removed: frozenset
    seq: int = 0
    capacity: int | None = None


def membership_events(records, expected_activation):
    initial = None
    changes = []
    activation = None
    pin_seen = False
    for seq, ts, digest, payload_digest, p in records:
        if p["record"] == "qualification_started":
            if initial is None:
                initial = (ts, frozenset(map(address, p["membership"])))
                if len(initial[1]) != len(p["membership"]):
                    raise AuditError("duplicate initial membership")
                activation = p["activation_id"]
                if activation != expected_activation:
                    raise AuditError("membership first Start does not match active activation")
            continue  # later financial Starts do not reset structural membership
        if initial is None:
            continue  # pre-generation legacy records
        added, removed = frozenset(map(address, p["added"])), frozenset(map(address, p["removed"]))
        if len(added) != len(p["added"]) or len(removed) != len(p["removed"]):
            raise AuditError("duplicate wallet in membership change")
        if (activation == PIN_ACTIVATION and seq == 28) or digest == PIN_HASH or payload_digest == PIN_PAYLOAD:
            if (activation, seq, digest, payload_digest, p["reason"]) != (
                    PIN_ACTIVATION, 28, PIN_HASH, PIN_PAYLOAD, "full_rerank"):
                raise AuditError("historical membership repair pin mismatch")
            if removed & PIN_WALLETS:
                raise AuditError("historical membership repair overlaps removals")
            removed |= PIN_WALLETS
            pin_seen = True
        capacity = p["capacity"]
        if type(capacity) is not int or capacity < 0:
            raise AuditError("invalid recorded membership capacity")
        changes.append(Change(ts, added, removed, seq, capacity))
    if initial is None or (activation == PIN_ACTIVATION and not pin_seen):
        raise AuditError("paper.log missing generation Start or historical repair pin")
    return initial, changes


def reconstruct(initial, changes, start, end, current):
    """Forward replay, clipped half-open intervals. Current is a check, not a seed."""
    initial_ts, members = initial
    if initial_ts > start:
        raise AuditError("day predates durable membership baseline")
    active = {w: initial_ts for w in members}
    intervals = defaultdict(list)
    last = initial_ts

    def finish(w, at):
        a = max(start, active.pop(w))
        b = min(end, at)
        if a < b:
            intervals[w].append((a, b))

    for c in changes:
        if c.ts < last or c.removed - active.keys() or c.added & active.keys() or c.added & c.removed:
            raise AuditError(f"invalid membership transition at paper sequence {c.seq}")
        for w in c.removed:
            finish(w, c.ts)
        active.update({w: c.ts for w in c.added})
        if c.capacity is not None and len(active) > c.capacity:
            raise AuditError(f"membership exceeds capacity at paper sequence {c.seq}")
        last = c.ts
    if set(active) != set(current):
        missing = sorted(set(current) - active.keys())
        extra = sorted(active.keys() - set(current))
        raise AuditError(f"membership roll-forward mismatch: missing {missing}; extra {extra}")
    for w in list(active):
        finish(w, end)
    return dict(intervals)


def membership(start, end, activation, conf):
    # Read watchlist on both sides of the log snapshot to catch concurrent rotation.
    before = current_watchlist(conf)
    path = str(PurePosixPath(activation.generation_dir) / "paper.log")
    args = shlex.join(["python3", "-", path, str(MAX_LOG)])
    raw = command(SSH + [args], "paper.log", REMOTE_LOG.encode())
    after = current_watchlist(conf)
    if before != after:
        raise AuditError("current watchlist changed during membership read; retry")
    try:
        records, sequence, tail = paper_records(raw)
        initial, changes = membership_events(records, activation.activation_id)
    except (ValueError, TypeError, KeyError, IndexError, OverflowError, RecursionError):
        raise AuditError("paper.log invalid or incomplete input structure; raw output suppressed") from None
    intervals = reconstruct(initial, changes, start, end, after)
    return intervals, f"{len(after)} current wallets match exactly; paper sequence {sequence}, tail {ct(tail)}"


def fetch_json(base, params):
    url = base + "?" + urllib.parse.urlencode(params)
    for attempt in range(6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code != 429 and not 500 <= e.code < 600:
                raise AuditError(f"public API HTTP {e.code}") from None
            retry = e.headers.get("Retry-After", "")
            delay = float(retry) if re.fullmatch(r"\d+(\.\d+)?", retry) else 2 + 2 * attempt
        except (OSError, ValueError, http.client.HTTPException):
            delay = 1 + attempt
        if attempt < 5:
            clock.sleep(min(delay, 30))
    raise AuditError("public API exhausted six attempts")


def pull_wallet(wallet, start, end, fetch=fetch_json):
    """Keyset pages with unchanged filters; no inferred end from row count."""
    base = {"user": wallet, "start": start - 1, "end": end, "limit": 1000, "sort_direction": "ASC"}
    cursor, seen, rows, last_ts = None, set(), [], start - 1
    previous_data = None
    for pages in range(1, 10001):
        params = dict(base)
        if cursor is not None:
            params["cursor"] = cursor
        page = fetch("https://data-api.polymarket.com/v2/activity", params)
        if not isinstance(page, dict) or not isinstance(page.get("data"), list) or not isinstance(page.get("pagination"), dict):
            raise AuditError("incomplete activity page shape")
        paging, data = page["pagination"], page["data"]
        if type(paging.get("has_more")) is not bool or len(data) > 1000:
            raise AuditError("incomplete activity pagination metadata")
        if cursor is not None and (not data or data == previous_data):
            raise AuditError("activity pagination made no progress")
        previous_data = data
        for r in data:
            if not isinstance(r, dict) or type(r.get("timestamp")) is not int or not isinstance(r.get("type"), str):
                raise AuditError("malformed activity row")
            ts = r["timestamp"]
            if not start - 1 <= ts <= end or ts < last_ts:
                raise AuditError("activity cursor returned out-of-range or unordered rows")
            last_ts = ts
            if r["type"] == "TRADE":
                if address(r.get("proxy_wallet")) != wallet or r.get("side") not in ("BUY", "SELL"):
                    raise AuditError("invalid public trade wallet or side")
                if r.get("is_combo") is True:
                    continue  # a parlay; pe-service never copies one (crates/position-ledger/src/lib.rs, RawOnly)
                condition(r.get("condition_id"))
                if not isinstance(r.get("transaction_hash"), str) or not re.fullmatch(r"0x[0-9a-fA-F]{64}", r["transaction_hash"]):
                    raise AuditError("missing public trade tx")
                try:
                    invalid_numeric = any(type(r.get(k)) not in (int, float)
                                          or not math.isfinite(r[k]) or r[k] < 0 for k in ("price", "size"))
                except (OverflowError, ValueError):
                    invalid_numeric = True
                if invalid_numeric:
                    raise AuditError("invalid public trade price or size")
                if not all(isinstance(r.get(k), str) and r[k] for k in ("slug", "outcome")):
                    raise AuditError("missing public trade slug or outcome")
            if start <= ts < end:
                rows.append(r)
        if not paging["has_more"]:
            if "next_cursor" not in paging or paging["next_cursor"] is not None:
                raise AuditError("terminal activity page must have explicit null next_cursor")
            return rows, pages
        cursor = paging.get("next_cursor")
        if not data or not isinstance(cursor, str) or not cursor or cursor in seen:
            raise AuditError("truncated activity pull: empty page or absent/repeated next_cursor")
        seen.add(cursor)
        clock.sleep(0.1)
    raise AuditError("activity pagination exceeded 10000 pages")


def overlaps_second(sec, spans):
    return any(sec + 1 > a and sec < b for a, b in spans)


def first_buys(public, intervals, start, end):
    """Find first BUY before filtering to day/membership; retain all same-second pieces."""
    groups = {}
    for wallet, rows in public.items():
        for r in rows:
            if r.get("type") != "TRADE" or r.get("side") != "BUY":
                continue
            key = wallet, condition(r["condition_id"])
            old = groups.get(key)
            if old is None or r["timestamp"] < old[0]["timestamp"]:
                groups[key] = [r]
            elif r["timestamp"] == old[0]["timestamp"]:
                old.append(r)
    return {k: rs for k, rs in groups.items()
            if start <= rs[0]["timestamp"] < end
            and overlaps_second(rs[0]["timestamp"], intervals.get(k[0], ()))}


def gamma_objects(parent, field):
    objects = parent.get(field)
    if objects is None:
        return []
    if not isinstance(objects, list) or any(not isinstance(obj, dict) for obj in objects):
        raise AuditError(f"malformed Gamma {field} objects")
    return objects


def gamma_recurrence(cid, fetch=fetch_json, public_slugs=()):
    base = "https://gamma-api.polymarket.com/markets"
    for params in ({"condition_ids": cid, "closed": "true"}, {"condition_ids": cid}):
        rows = fetch(base, params)
        if not isinstance(rows, list):
            raise AuditError("malformed Gamma markets response")
        matches = [m for m in rows if isinstance(m, dict) and str(m.get("conditionId", "")).lower() == cid]
        if len(matches) > 1:
            raise AuditError("ambiguous Gamma condition")
        if matches:
            events = gamma_objects(matches[0], "events")
            event_series = [gamma_objects(event, "series") for event in events]
            series = event_series[0] if event_series else []
            recurrence = series[0].get("recurrence") if series else None
            if isinstance(recurrence, str) and recurrence.strip().lower() not in ("", "unknown"):
                return recurrence.strip()
            # A returned market without a series recurrence is not copy-eligible: pe-service refuses every market
            # whose recurrence is not exactly "15m" (crates/service/src/orchestrator.rs:3903). Keep it unknown only
            # when the slug looks like a 15-minute series, so a damaged reply cannot hide a real 15m market.
            slug = str(matches[0].get("slug") or "").lower()
            return None if "15m" in slug or any("15m" in s.lower() for s in public_slugs) else NO_SERIES
    return None


def ledger(wallets, start, end, activation):
    if not wallets:
        return []
    path = str(PurePosixPath(activation.generation_dir) / "paper_state.db")
    args = shlex.join(["python3", "-", path, str(int(start)), str(int(end)),
                       ",".join(map(address, sorted(wallets)))])
    rows = json_lines(command(SSH + [args], "service ledger", REMOTE_LEDGER.encode()), "service ledger")
    if any(not isinstance(r, list) or len(r) != 2 or not isinstance(r[0], str)
           or not isinstance(r[1], list) for r in rows):
        raise AuditError("service ledger malformed wallet response")
    if len(rows) != len(wallets) or {r[0] for r in rows} != set(wallets):
        raise AuditError("service ledger incomplete wallet coverage")
    for wallet, groups in rows:
        for g in groups:
            if (not isinstance(g, dict) or g.get("wallet") != wallet
                    or type(g.get("epoch")) is not int or not start <= g["epoch"] < end
                    or not isinstance(g.get("stid"), str) or not g["stid"]
                    or any(g.get(k) is not None and not isinstance(g[k], str)
                           for k in ("market", "tx", "side", "gate", "no_copy",
                                     "state", "terminal", "reason"))):
                raise AuditError("service ledger malformed trade record")
    return [g for _, groups in rows for g in groups]


def fills(start, end, conf):
    rows = rest_rows(conf, "paper_fills", "leader_wallet,market_id,source_trade_id,entry_unix,idempotency_key",
                     "idempotency_key", side="eq.buy",
                     **{"or": f"(entry_unix.is.null,and(entry_unix.gte.{start},entry_unix.lt.{end}))"})
    out = []
    for row in rows:
        ts, stid = row["entry_unix"], row["source_trade_id"]
        if type(ts) is not int:
            raise AuditError("paper fill has unknown entry time")
        if not start <= ts < end or (stid is not None and not isinstance(stid, str)):
            raise AuditError("malformed or out-of-range paper fill")
        out.append(dict(wallet=address(row["leader_wallet"]), market=condition(row["market_id"]),
                        stid=stid, epoch=ts, key=row["idempotency_key"]))
    return out


def classify(first, recurrence, groups, copies, intervals=None, later_evidence=None):
    by_pair, by_tx, filled = defaultdict(list), defaultdict(list), defaultdict(list)
    for g in groups:
        if g.get("market"):
            by_pair[g["wallet"], g["market"].lower()].append(g)
        if g.get("tx"):
            by_tx[g["wallet"], g["tx"].lower()].append(g)
    for f in copies:
        filled[f["wallet"], f["market"]].append(f)
    outcomes, reasons, issues = {}, Counter(), []
    for key, pieces in first.items():
        rec = recurrence.get(key[1])
        if not rec:
            outcomes[key] = ("unknown recurrence", None)
            issues.append(f"unknown recurrence: {key[1]} ({pieces[0]['slug']})")
            continue
        if rec != "15m":
            outcomes[key] = ("non-15m", rec)
            if filled.get(key):
                # The service only copies exactly-15m markets; a copy here means our recurrence reading is wrong.
                issues.append(f"{key[0]} {key[1]}: copied, but Gamma recurrence reads {rec}")
            continue
        txs = {r["transaction_hash"].lower() for r in pieces}
        sec = pieces[0]["timestamp"]
        boundary = intervals is not None and not any(
            a <= sec and sec + 1 <= b for a, b in intervals.get(key[0], ()))
        records = {}
        tx_only = set()
        for tx in txs:
            for g in by_tx.get((key[0], tx), ()):
                market, side = (g.get("market") or "").lower(), (g.get("side") or "").lower()
                if market in ("", key[1]) and side in ("", "buy"):
                    if market and side:
                        records[g["stid"]] = g
                    else:
                        tx_only.add(g["stid"])
        # Judge the complete first-second market group, not an individual tx.
        # Same-second pieces can carry other tx hashes; later pieces cannot
        # supply a refusal for a missing first buy.
        for g in by_pair.get(key, ()):
            if g["epoch"] == sec and (g.get("side") or "").lower() == "buy":
                records[g["stid"]] = g
        gs = list(records.values())
        if filled.get(key):
            later = {g["stid"]: g for g in by_pair.get(key, ())
                     if g["stid"] not in records and (g.get("side") or "").lower() == "buy"}
            conflicting = [later[f["stid"]] for f in filled[key] if f.get("stid") and f["stid"] in later]
            if conflicting:
                if boundary:
                    outcomes[key] = ("unresolved", "admission/removal second; order unknown")
                    issues.append(f"{key[0]} {key[1]}: {outcomes[key][1]}")
                else:
                    outcomes[key] = ("missed", "a later buy was copied, not the first")
                    if later_evidence is not None:
                        later_evidence[key] = conflicting
                continue
            exact = any(f.get("stid") in records or f.get("stid") in tx_only for f in filled[key])
            outcomes[key] = ("copied", "source trade / tx matched" if exact else "wallet + market")
            continue
        terminal_reasons = {g["reason"] for g in gs if g.get("state") == "terminal" and g.get("reason")}
        no_copy = {g["no_copy"] for g in gs if g.get("no_copy")}
        gates = {g["gate"] for g in gs if g.get("gate") and g["gate"] != "admitted"}
        # A decision marked fill without its Supabase fill, or open decision, is not a refusal.
        if any(g.get("terminal") == "fill" or g.get("state") == "open" for g in gs):
            outcomes[key] = ("unresolved", "open decision or missing paper fill")
        elif terminal_reasons or no_copy or gates:
            reason = " | ".join(sorted(terminal_reasons or no_copy or gates))
            outcomes[key] = ("refused, recorded", reason)
            reasons[reason] += 1
        elif gs:
            outcomes[key] = ("unresolved", "service record without a recorded refusal reason")
        elif tx_only:
            outcomes[key] = ("unresolved", "transaction-only service record without market identity")
        else:
            outcomes[key] = ("missed", "no matching paper buy or service trade record")
        if boundary and outcomes[key][0] != "refused, recorded":
            outcomes[key] = ("unresolved", "admission/removal second; order unknown")
        if outcomes[key][0] == "unresolved":
            issues.append(f"{key[0]} {key[1]}: {outcomes[key][1]}")
    return outcomes, reasons, sorted(set(issues))


def markdown(value):
    return str(value).replace("|", "&#124;").replace("\n", " ").replace("\r", " ").replace("<", "&lt;").replace(">", "&gt;")


def trade_evidence(r):
    return f"{ct(r['timestamp'])} (unix {r['timestamp']}), tx `{r['transaction_hash']}`, {markdown(r['side'])} {markdown(r['outcome'])}, price {r['price']}, size {r['size']}"


def render(day, intervals, proof, first, outcomes, reasons, issues, day_fills, pages,
           later_evidence=None, public=None):
    counts = Counter(o[0] for o in outcomes.values())
    verdict = "UNVERIFIED" if issues else "NOT CLEAN" if counts["missed"] else "CLEAN"
    why = f"{len(issues)} incomplete/unresolved input(s)" if issues else f"{counts['missed']} missed; all inputs complete"
    lines = [f"# {day} CT — {verdict}: {why}", ""]
    if issues:
        lines += ["**Why unverified:**", *[f"- {markdown(i)}" for i in issues], ""]
    if intervals is not None:
        lines += [f"**Followed wallets ({len(intervals)}):** {SOURCE}; {proof}.",
                  "Intervals are half-open, clipped to the CT day.", ""]
        for w, spans in sorted(intervals.items()):
            lines.append(f"- `{w}`: " + "; ".join(f"{ct(a)} → {ct(b)}" for a, b in spans))
        lines.append("")
    if first is not None:
        eligible = sum(counts[c] for c in ("copied", "refused, recorded", "missed", "unresolved"))
        lines += ["**Counts**" + (" (partial, not a clean-day proof)" if issues else ""), "",
                  f"- Public first buys while followed: {len(first)}",
                  f"- 15-minute: {eligible}; non-15-minute: {counts['non-15m']}; unknown recurrence: {counts['unknown recurrence']}",
                  f"- Copied: {counts['copied']} ({sum(o == ('copied', 'source trade / tx matched') for o in outcomes.values())} with source trade / tx evidence)",
                  f"- Refused, recorded: {counts['refused, recorded']}",
                  *[f"  - {markdown(r)}: {n}" for r, n in reasons.most_common()],
                  f"- Missed: {counts['missed']}; unresolved 15-minute: {counts['unresolved']}",
                  f"- Supabase paper BUY rows by entry time during D: {day_fills}",
                  f"- Public activity pages read: {pages}", "", "**Misses**", ""]
        for key, (status, detail) in sorted(outcomes.items(), key=lambda item: first[item[0]][0]["timestamp"]):
            if status != "missed":
                continue
            lines.append(f"- Wallet `{key[0]}`, market `{key[1]}` ({markdown(first[key][0]['slug'])}): {detail}.")
            for r in first[key]:
                lines.append(f"  - {trade_evidence(r)}")
            for g in (later_evidence or {}).get(key, ()):
                lines.append(f"  - Later copied BUY: source trade ID `{markdown(g['stid'])}`, "
                             f"{ct(g['epoch'])} (unix {g['epoch']}), tx `{markdown(g.get('tx') or 'unknown')}`.")
                for r in (public or {}).get(key[0], ()):
                    if (r.get("type") == "TRADE" and r.get("side") == "BUY"
                            and r["condition_id"].lower() == key[1]
                            and g.get("tx") and r["transaction_hash"].lower() == g["tx"].lower()):
                        lines.append(f"    - Public trade: {trade_evidence(r)}")
        if not counts["missed"]:
            lines.append("None identified." if issues else "None.")
    return "\n".join(lines) + "\n", 1 if issues else 0


def run(day):
    start, end = day_bounds(day)
    intervals = first = None
    proof = ""
    outcomes, reasons, issues = {}, Counter(), []
    public, later_evidence = {}, {}
    pages = day_fills = 0
    try:
        if end > datetime.now(UTC).timestamp():
            raise AuditError("CT day has not ended")
        conf = read_config()
        activation = read_activation()
        intervals, proof = membership(start, end, activation, conf)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {w: pool.submit(pull_wallet, w, start - LOOK_BACK_SECONDS, end) for w in intervals}
            for w, future in futures.items():
                try:
                    public[w], n = future.result()
                    pages += n
                except AuditError as e:
                    issues.append(f"activity pull {w}: {e}")
        # Do not classify partially pulled wallets, or publish definitive misses if
        # membership / service rows failed. Other completed wallets remain useful.
        first = first_buys(public, intervals, start, end)
        recurrences = {}
        public_slugs = defaultdict(set)
        for (_, cid), pieces in first.items():
            public_slugs[cid].update(r["slug"] for r in pieces)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {cid: pool.submit(gamma_recurrence, cid, public_slugs=public_slugs[cid])
                       for cid in sorted(public_slugs)}
            for cid, future in futures.items():
                try:
                    recurrences[cid] = future.result()
                except AuditError as e:
                    issues.append(f"Gamma {cid}: {e}")
        service = ledger(intervals, start - LOOK_BACK_SECONDS, end + LOOK_BACK_SECONDS, activation)
        copies = fills(start - LOOK_BACK_SECONDS, end + LOOK_BACK_SECONDS, conf)
        after = read_activation()
        if (after.generation_dir, after.activation_id) != (activation.generation_dir, activation.activation_id):
            raise AuditError("active generation changed during audit; retry")
        if after.era_id != activation.era_id:
            raise AuditError("financial-era activation_id changed during audit; retry")
        if (after.era_inode, after.era_ctime_ns) != (activation.era_inode, activation.era_ctime_ns):
            raise AuditError("financial-era manifest replaced or changed during audit; retry")
        day_fills = sum(start <= f["epoch"] < end for f in copies)
        outcomes, reasons, uncertain = classify(first, recurrences, service, copies, intervals, later_evidence)
        issues.extend(uncertain)
        for f in copies:
            key, sec = (f["wallet"], f["market"]), f["epoch"]
            if (start <= sec < end and overlaps_second(sec, intervals.get(key[0], ()))
                    and key not in first):
                issues.append(f"service copy with no public buy: {key[0]} {key[1]} {ct(sec)}")
    except AuditError as e:
        issues.append(str(e))
        if not outcomes:
            first = None
    return render(day, intervals, proof, first, outcomes, reasons, issues, day_fills, pages,
                  later_evidence, public)


def coverage_gaps(folder, day):
    earlier = []
    for path in folder.glob("*.md"):
        try:
            previous = date.fromisoformat(path.stem)
        except ValueError:
            continue
        if previous.isoformat() == path.stem and previous < day and path.is_file():
            earlier.append(previous)
    if earlier:
        expected = max(earlier) + timedelta(days=1)
    else:
        try:
            expected = date.fromisoformat((folder / "first-day").read_text().strip())
        except FileNotFoundError:
            expected = FIRST_EXPECTED_DAY
    return [expected + timedelta(days=i) for i in range((day - expected).days)]


def write_report(path, output):
    # A crashed write must not leave anything that looks like a completed day's report.
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".", suffix=".tmp", delete=False) as f:
            tmp = Path(f.name)
            f.write(output)
        os.replace(tmp, path)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def format_alert(day, path, output, gaps):
    """Use the report's evidence verbatim, omitting routine counts and membership details."""
    heading = output.splitlines()[0]
    if heading.startswith(f"# {day} CT — CLEAN:") and not gaps:
        return ""
    lines = [heading.removeprefix("# "), f"Full report: {path}"]
    if heading.startswith(f"# {day} CT — UNVERIFIED:"):
        lines.append("Partial findings (not a complete-day proof).")
    if gaps:
        lines += ["Unverified coverage gaps (investigate with --report --day D):",
                  *[f"- {gap}" for gap in gaps]]
    # These are exact section headings emitted by render(). Reuse the complete
    # miss and reason text so alert delivery cannot truncate or omit evidence.
    _, marker, tail = output.partition("\n**Why unverified:**\n")
    if marker:
        lines += ["Why unverified:", tail.split("\n\n", 1)[0]]
    _, marker, tail = output.partition("\n**Misses**\n")
    if marker:
        lines += ["Misses:", tail.strip()]
    return "\n".join(lines)


def watchdog(day, folder):
    output, _ = run(day)
    folder.mkdir(parents=True, exist_ok=True)
    gaps = coverage_gaps(folder, day)
    path = folder / f"{day}.md"
    write_report(path, output)
    alert = format_alert(day, path, output, gaps)
    if alert:
        print(alert)
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--report", action="store_true", help="print full report instead of watchdog alert")
    p.add_argument("--day", type=date.fromisoformat, help="CT day (YYYY-MM-DD), with --report only")
    args = p.parse_args(argv)
    if args.day is not None and not args.report:
        p.error("--day requires --report")
    day = args.day or audit_day(datetime.now(UTC))
    if args.report:
        output, status = run(day)
        print(output, end="")
        return status
    return watchdog(day, REPORT_DIR)


def safe_crash(exc_type, _error, _traceback):
    # Unexpected exceptions still terminate the script (Hermes sends its failure
    # notice). Do not print an exception's message or chained exceptions: a
    # transport failure may carry a request URL or credentials.
    print(f"missed-copy check crashed ({exc_type.__name__}); details suppressed", file=sys.stderr)


if __name__ == "__main__":
    sys.excepthook = safe_crash
    raise SystemExit(main())
