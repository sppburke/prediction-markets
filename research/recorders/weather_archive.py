#!/usr/bin/env python3
"""$0/mo US Weather Archive & Live Collector for Kalshi daily-high/low EMOS + ASOS nowcasting.

Pulls strictly free official public sources with zero GRIB2 C-library dependencies:
  1. NOAA NBM plain-text probabilistic station bulletins (`blend_nbptx` on public AWS S3):
     station-exact mean (TXNMN), ensemble SD (TXNSD), and 10/25/50/75/90th percentiles (TXNP1..9).
  2. Iowa Environmental Mesonet (IEM) NWS CLI daily settlement truth (`json/cli.py`).
  3. IEM 1-minute historical ASOS station observations (`asos1min.py`, ~1–2 mo NCEI lag).
  4. Official NWS API real-time 5-minute station observations (`api.weather.gov/stations/{icao}/observations`).
"""
from __future__ import annotations

import argparse
import csv
from datetime import date, datetime, timedelta, timezone
import http.client
import io
import json
from pathlib import Path
import re
import sys
import time
from typing import Any, Iterable, Sequence
import urllib.error
import urllib.request

from parquet_sink import (
    DEFAULT_MIN_FREE_GIB,
    DiskGuardError,
    MemGuardError,
    ParquetTableSink,
    to_float,
)

DEFAULT_OUT_ROOT = Path("/mnt/data/market-data/local/weather")
NBM_S3_BASE = "https://noaa-nbm-grib2-pds.s3.amazonaws.com"
IEM_CLI_URL = "https://mesonet.agron.iastate.edu/json/cli.py"
IEM_ASOS1M_URL = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos1min.py"
NWS_OBS_URL = "https://api.weather.gov/stations/{station}/observations?limit={limit}"
KALSHI_REST_BASE = "https://api.elections.kalshi.com/trade-api/v2"
USER_AGENT = "prediction-markets-weather-archive/1.0 (research; contact: local)"

# All 25 active US Kalshi daily-high (CLIxxx) airport stations verified 2026-12-25 (26/26 in NBM nbptx).
DEFAULT_US_STATIONS = (
    "KAUS", "KDEN", "KLAX", "KMIA", "KNYC", "KPHL", "KMDW", "KATL", "KBOS",
    "KDFW", "KDCA", "KEWR", "KHOU", "KLAS", "KMSP", "KMSY", "KOKC", "KMCO",
    "KPHX", "KSAN", "KSAT", "KSDF", "KSEA", "KSFO", "KTTN",
)

CLI_CODE_RE = re.compile(r"\(CLI([A-Z]{3})\)")
NBM_HDR_RE = re.compile(r"^\s*([A-Z0-9]{3,8})\s+NBM\s+NBP\s+GUIDANCE\s+(\d{2}/\d{2}/\d{4})\s+(\d{4})\s+UTC")

NBM_SCHEMA = (
    ("cycle_utc", "string"),
    ("station", "string"),
    ("valid_utc", "string"),
    ("fhr", "int64"),
    ("valid_hour_utc", "int64"),
    ("is_high", "bool"),
    ("txn_mean_f", "float64"),
    ("txn_sd_f", "float64"),
    ("txn_p10_f", "float64"),
    ("txn_p25_f", "float64"),
    ("txn_p50_f", "float64"),
    ("txn_p75_f", "float64"),
    ("txn_p90_f", "float64"),
)

CLI_SCHEMA = (
    ("station", "string"),
    ("valid_date", "string"),
    ("high_f", "float64"),
    ("low_f", "float64"),
    ("precip_in", "float64"),
    ("snow_in", "float64"),
    ("product_id", "string"),
)

NWS_OBS_SCHEMA = (
    ("ts_recv_ns", "int64"),
    ("station", "string"),
    ("obs_utc", "string"),
    ("temp_c", "float64"),
    ("temp_f", "float64"),
    ("dewpoint_c", "float64"),
    ("text_desc", "string"),
)

ASOS1M_SCHEMA = (
    ("station", "string"),
    ("obs_utc", "string"),
    ("temp_f", "float64"),
)


def extract_cli_station(rules_primary: str) -> str | None:
    """Extract the 4-letter US ICAO station from Kalshi rules_primary (e.g. `(CLIMDW)` -> `KMDW`)."""
    m = CLI_CODE_RE.search(rules_primary or "")
    return f"K{m.group(1)}" if m else None


def _parse_nbm_fields(line: str, n_cols: int) -> list[str]:
    """Parse fixed 4-char NBM columns after the 7-char prefix (leading space + 5-char label + space)."""
    body = line[7:]
    vals: list[str] = []
    for idx in range(n_cols):
        chunk = body[idx * 4 : (idx + 1) * 4]
        vals.append(chunk.replace("|", "").strip())
    return vals


def parse_nbm_nbptx_stream(
    lines: Iterable[str],
    target_stations: Sequence[str],
) -> list[tuple[Any, ...]]:
    """Stream-parse NOAA NBM `blend_nbptx` text bulletins in O(1) RAM per station block."""
    wanted = {s.upper() for s in target_stations}
    rows: list[tuple[Any, ...]] = []
    cur_station: str | None = None
    cur_cycle: datetime | None = None
    block: dict[str, str] = {}

    def _emit() -> None:
        if cur_station is None or cur_cycle is None:
            return
        fhr_line = block.get("FHR")
        utc_line = block.get("UTC")
        if not fhr_line or not utc_line:
            return
        # Determine exact column count from FHR tokens
        raw_fhrs = fhr_line[6:].replace("|", " ").split()
        n_cols = len(raw_fhrs)
        if n_cols == 0:
            return
        fhrs = _parse_nbm_fields(fhr_line, n_cols)
        utcs = _parse_nbm_fields(utc_line, n_cols)
        series_map = {
            k: _parse_nbm_fields(block[k], n_cols) if k in block else [""] * n_cols
            for k in ("TXNMN", "TXNSD", "TXNP1", "TXNP2", "TXNP5", "TXNP7", "TXNP9")
        }
        cycle_iso = cur_cycle.strftime("%Y-%m-%dT%H:%M:%SZ")
        for i in range(n_cols):
            if not fhrs[i].isdigit() or not utcs[i].isdigit():
                continue
            fhr = int(fhrs[i])
            valid_hr = int(utcs[i])
            valid_dt = cur_cycle + timedelta(hours=fhr)
            # In NBM guidance, 00 UTC TXN represents daytime MAX temp; 12 UTC represents overnight MIN.
            is_high = valid_hr == 0
            mn = to_float(series_map["TXNMN"][i])
            if mn != mn:  # NaN check
                continue
            rows.append((
                cycle_iso,
                cur_station,
                valid_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                fhr,
                valid_hr,
                is_high,
                mn,
                to_float(series_map["TXNSD"][i]),
                to_float(series_map["TXNP1"][i]),
                to_float(series_map["TXNP2"][i]),
                to_float(series_map["TXNP5"][i]),
                to_float(series_map["TXNP7"][i]),
                to_float(series_map["TXNP9"][i]),
            ))

    for raw_line in lines:
        m = NBM_HDR_RE.match(raw_line)
        if m:
            _emit()
            st = m.group(1)
            if st in wanted:
                cur_station = st
                cur_cycle = datetime.strptime(f"{m.group(2)} {m.group(3)}", "%m/%d/%Y %H%M").replace(tzinfo=timezone.utc)
                block = {}
            else:
                cur_station = None
                cur_cycle = None
                block = {}
            continue
        if cur_station is None:
            continue
        label = raw_line[:6].strip()
        if label in ("UTC", "FHR", "TXNMN", "TXNSD", "TXNP1", "TXNP2", "TXNP5", "TXNP7", "TXNP9"):
            block[label] = raw_line.rstrip("\r\n")
    _emit()
    return rows


def parse_iem_cli_json(doc: dict[str, Any]) -> list[tuple[Any, ...]]:
    """Normalize IEM NWS CLI daily climate report rows."""
    rows: list[tuple[Any, ...]] = []
    for item in doc.get("results") or ():
        st = str(item.get("station") or "").upper()
        valid = str(item.get("valid") or "")
        if not st or not valid:
            continue
        rows.append((
            st,
            valid,
            to_float(item.get("high")),
            to_float(item.get("low")),
            to_float(item.get("precip")),
            to_float(item.get("snow")),
            str(item.get("product") or ""),
        ))
    return rows


def parse_nws_observations_json(station: str, doc: dict[str, Any], recv_ns: int) -> list[tuple[Any, ...]]:
    """Normalize NWS API 5-minute/hourly station observation GeoJSON."""
    rows: list[tuple[Any, ...]] = []
    st = station.upper()
    for feat in doc.get("features") or ():
        props = feat.get("properties") or {}
        ts = str(props.get("timestamp") or "")
        if not ts:
            continue
        tc = to_float((props.get("temperature") or {}).get("value"))
        tf = (tc * 9.0 / 5.0 + 32.0) if tc == tc else float("nan")
        dc = to_float((props.get("dewpoint") or {}).get("value"))
        rows.append((recv_ns, st, ts, tc, tf, dc, str(props.get("textDescription") or "")))
    return rows


def parse_iem_asos_1m_csv(station: str, csv_text: str) -> list[tuple[Any, ...]]:
    """Normalize IEM 1-minute historical ASOS CSV download."""
    rows: list[tuple[Any, ...]] = []
    st = station.upper()
    reader = csv.DictReader(io.StringIO(csv_text))
    for rec in reader:
        ts = str(rec.get("valid(UTC)") or rec.get("valid") or "").strip()
        tf = to_float(rec.get("tmpf"))
        if ts and tf == tf:
            rows.append((st, ts, tf))
    return rows


def _http_get_bytes(url: str, *, timeout: int = 30) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json,*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


class _UnavailableBulletin(Exception):
    """Abort the streaming parser before any partial bulletin reaches the sink."""


def _nbm_lines(url: str, *, live: bool) -> Iterable[str]:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    received = 0
    try:
        with urllib.request.urlopen(req, timeout=60) as response:
            length = response.headers.get("Content-Length", "").strip()
            for raw in response:
                received += len(raw)
                yield raw.decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        if exc.code == 404 or (live and 500 <= exc.code < 600):
            raise _UnavailableBulletin(f"HTTP {exc.code}") from exc
        raise
    except (OSError, http.client.HTTPException) as exc:
        if not live:
            raise
        raise _UnavailableBulletin(repr(exc)) from exc
    # HTTPResponse iteration can stop at premature EOF without raising IncompleteRead.
    if length.isdecimal() and received != int(length):
        raise _UnavailableBulletin(f"received {received}/{length} bytes")


def collect_nbm(
    out_root: Path, stations: Sequence[str], day_str: str, cycles: Sequence[str], min_free_gib: int,
    *, live: bool = False,
) -> int:
    ymd = day_str.replace("-", "")
    sink = ParquetTableSink(out_root, "nbm_station", NBM_SCHEMA, min_free_gib=min_free_gib, default_date_tag=day_str)
    for cyc in cycles:
        url = f"{NBM_S3_BASE}/blend.{ymd}/{cyc}/text/blend_nbptx.t{cyc}z"
        try:
            rows = parse_nbm_nbptx_stream(_nbm_lines(url, live=live), stations)
        except _UnavailableBulletin as exc:
            print(f"  Skipping NBM {day_str} {cyc}z ({exc})", flush=True)
            continue
        sink.extend(rows)
    sink.flush()
    return sink.total_written_rows


def _station_bytes(url: str, source: str, *, live: bool) -> bytes | None:
    try:
        return _http_get_bytes(url, timeout=20)
    except urllib.error.HTTPError as exc:
        print(f"  Skipping {source} (HTTP {exc.code})", flush=True)
    except (OSError, http.client.HTTPException) as exc:
        if not live:
            raise
        print(f"  Skipping {source} ({exc!r})", flush=True)
    return None


def collect_iem_cli(
    out_root: Path, stations: Sequence[str], year: int, min_free_gib: int, *, live: bool = False,
) -> int:
    sink = ParquetTableSink(out_root, "iem_cli", CLI_SCHEMA, min_free_gib=min_free_gib, default_date_tag=str(year))
    for st in stations:
        url = f"{IEM_CLI_URL}?station={st}&year={year}"
        raw = _station_bytes(url, f"IEM CLI {st} {year}", live=live)
        if raw is None:
            continue
        sink.extend(parse_iem_cli_json(json.loads(raw)))
        time.sleep(0.15)
    sink.flush()
    return sink.total_written_rows


def collect_nws_live(out_root: Path, stations: Sequence[str], limit: int, min_free_gib: int) -> int:
    sink = ParquetTableSink(out_root, "nws_obs_5m", NWS_OBS_SCHEMA, min_free_gib=min_free_gib)
    for st in stations:
        url = NWS_OBS_URL.format(station=st, limit=limit)
        raw = _station_bytes(url, f"NWS obs {st}", live=True)
        if raw is None:
            continue
        recv_ns = time.time_ns()
        sink.extend(parse_nws_observations_json(st, json.loads(raw), recv_ns))
        time.sleep(0.15)
    sink.flush()
    return sink.total_written_rows


def collect_asos_1m(out_root: Path, stations: Sequence[str], year_month: str, min_free_gib: int) -> int:
    y, m = (int(x) for x in year_month.split("-", 1))
    d1 = date(y, m, 1)
    d2 = date(y + (1 if m == 12 else 0), 1 if m == 12 else m + 1, 1)
    sink = ParquetTableSink(
        out_root,
        "iem_asos_1m",
        ASOS1M_SCHEMA,
        min_free_gib=min_free_gib,
        default_date_tag=year_month,
    )
    for st in stations:
        st3 = st[1:] if len(st) == 4 and st.startswith("K") else st
        url = (
            f"{IEM_ASOS1M_URL}?station={st3}&vars=tmpf"
            f"&year1={d1.year}&month1={d1.month}&day1={d1.day}&hour1=0&minute1=0"
            f"&year2={d2.year}&month2={d2.month}&day2={d2.day}&hour2=0&minute2=0"
            f"&tz=UTC&what=download&delim=comma"
        )
        try:
            txt = _http_get_bytes(url, timeout=60).decode("utf-8", "replace")
            sink.extend(parse_iem_asos_1m_csv(st, txt))
            time.sleep(0.25)
        except urllib.error.HTTPError as e:
            print(f"  IEM 1m ASOS {st} {year_month} HTTP {e.code}; skipping", flush=True)
    sink.flush(date_tag=year_month)
    return sink.total_written_rows


def _latest_nbm_cycle(now_utc: datetime, cycles: Sequence[str]) -> tuple[str, str] | None:
    if not cycles:
        return None
    due_today = [hour for hour in cycles if int(hour) <= now_utc.hour]
    if due_today:
        return now_utc.date().isoformat(), max(due_today)
    yesterday = now_utc.date() - timedelta(days=1)
    return yesterday.isoformat(), max(cycles)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="$0/mo NOAA NBM + IEM CLI/ASOS + NWS live weather collector")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT_ROOT)
    ap.add_argument("--stations", default=",".join(DEFAULT_US_STATIONS))
    ap.add_argument("--nbm-date", default="", help="Single YYYY-MM-DD date to fetch NOAA NBM nbptx")
    ap.add_argument("--nbm-backfill-days", type=int, default=0, help="Fetch last N UTC days of NOAA NBM nbptx")
    ap.add_argument("--nbm-cycles", default="01,07,13,19",
                    help="UTC cycle hours (defaults to the NBM full-availability cycles %(default)s)")
    ap.add_argument("--cli-year", type=int, default=0, help="Fetch IEM NWS CLI daily settlement reports for YYYY")
    ap.add_argument("--asos1m-month", default="", help="Fetch IEM 1-min historical ASOS for YYYY-MM")
    ap.add_argument("--nws-live", action="store_true", help="Fetch latest 5-min/hourly NWS station observations")
    ap.add_argument("--nws-limit", type=int, default=48)
    ap.add_argument("--live-poll-secs", type=float, default=0.0,
                    help="When > 0, poll NWS every interval, retry the latest due NBM cycle until recorded, "
                         "and fetch IEM CLI once per configured cycle")
    ap.add_argument("--min-free-gib", type=int, default=DEFAULT_MIN_FREE_GIB)
    args = ap.parse_args(argv)

    stations = [s.strip().upper() for s in args.stations.split(",") if s.strip()]
    cycles = [c.strip().zfill(2) for c in args.nbm_cycles.split(",") if c.strip()]
    summary: dict[str, int] = {}

    try:
        if args.live_poll_secs > 0:
            import signal

            stop = False

            def _sig(_n, _f):
                nonlocal stop
                stop = True

            signal.signal(signal.SIGTERM, _sig)
            signal.signal(signal.SIGINT, _sig)
            last_nbm_written = last_iem_poll = None
            while not stop:
                n_obs = collect_nws_live(args.out, stations, args.nws_limit, args.min_free_gib)
                now_utc = datetime.now(timezone.utc)
                n_nbm = 0
                due = _latest_nbm_cycle(now_utc, cycles)
                if due and due != last_nbm_written:
                    day, hour = due
                    n_nbm = collect_nbm(args.out, stations, day, [hour], args.min_free_gib, live=True)
                    if n_nbm > 0:
                        last_nbm_written = due
                if due and due != last_iem_poll:
                    collect_iem_cli(args.out, stations, now_utc.year, args.min_free_gib, live=True)
                    last_iem_poll = due
                print(
                    f"[{now_utc.isoformat()}] weather poll: nws_obs_5m={n_obs} nbm_station={n_nbm}",
                    flush=True,
                )
                slept = 0.0
                while not stop and slept < args.live_poll_secs:
                    time.sleep(min(2.0, args.live_poll_secs - slept))
                    slept += 2.0
            return 0
        if args.nbm_date:
            summary["nbm_station"] = collect_nbm(args.out, stations, args.nbm_date, cycles, args.min_free_gib)
        elif args.nbm_backfill_days > 0:
            today = datetime.now(timezone.utc).date()
            tot = 0
            for offset in range(1, args.nbm_backfill_days + 1):
                day = (today - timedelta(days=offset)).isoformat()
                tot += collect_nbm(args.out, stations, day, cycles, args.min_free_gib)
            summary["nbm_station"] = tot
        if args.cli_year > 0:
            summary["iem_cli"] = collect_iem_cli(args.out, stations, args.cli_year, args.min_free_gib)
        if args.asos1m_month:
            summary["iem_asos_1m"] = collect_asos_1m(args.out, stations, args.asos1m_month, args.min_free_gib)
        if args.nws_live:
            summary["nws_obs_5m"] = collect_nws_live(args.out, stations, args.nws_limit, args.min_free_gib)
        print(json.dumps({"weather_rows_written": summary}), flush=True)
        return 0
    except DiskGuardError as exc:
        print(str(exc), file=sys.stderr)
        return 42
    except MemGuardError as exc:
        print(str(exc), file=sys.stderr)
        return 46


if __name__ == "__main__":
    raise SystemExit(main())
