"""Point-in-time weather features and coverage checks on explicit, projected inputs."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, localcontext
from itertools import chain
import re
from typing import Any, Iterable, Mapping, Sequence

_EPOCH = date(1970, 1, 1)
_MINUTE = 60_000_000_000
_HOUR = 60 * _MINUTE
_DAY = 24 * _HOUR

_HRRR = "noaa_hrrr_3km"
_NBM = "nbm_probabilistic_v5"
_MOS = "iem_mos"
_ASOS = "iem_asos_1m"
_CLI = "iem_cli"
_VARIABLES = {
    _HRRR: ("temp_f", "temp_3x3_mean_f", "temp_3x3_std_f"),
    _NBM: ("txn_mean_f", "txn_sd_f", "txn_p10_f", "txn_p25_f", "txn_p50_f", "txn_p75_f", "txn_p90_f"),
    _MOS: ("tmp", "dpt", "n_x", "wdr", "wsp", "sky", "p06", "p12", "q06", "q12"),
    _ASOS: ("temp_f",),
    _CLI: ("high_f", "low_f", "precip_in", "snow_in"),
}
_MODELS = {_HRRR: "HRRR", _NBM: "NBM"}
_FIELDS = {
    _HRRR: ("runtime_utc", "valid_utc", "lead_hr", "published_utc"),
    _NBM: ("runtime_utc", "valid_utc", "fhr", "published_utc", "etag", "is_multipart",
           "climate_date", "is_high"),
    _MOS: ("model", "runtime_utc", "ftime_utc"),
    _ASOS: ("obs_utc",),
    _CLI: ("valid_date", "product_id"),
}


def weather_columns(source: str, variable: str) -> tuple[str, ...]:
    if variable not in _VARIABLES.get(source, ()):
        raise ValueError("Unsupported weather source or variable")
    return ("station", *_FIELDS[source], variable)


def optional_weather_columns(source: str) -> tuple[str, ...]:
    """Explicit per-revision evidence on enriched fixtures, absent in the historical writers."""
    receipt = ("received_ns", "receipt_verified", "revision_id")
    return receipt + (("published_ns", "publication_verified") if source in (_MOS, _CLI) else ())


def _identity(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _valid_stations(values: tuple[str, ...]) -> bool:
    return (isinstance(values, tuple) and bool(values) and all(map(_identity, values))
            and len(set(values)) == len(values))


def _date(value: str) -> date:
    day = date.fromisoformat(value)
    if day.isoformat() != value:
        raise ValueError("Expected ISO calendar date")
    return day


def _midnight(day: date) -> int:
    return (day - _EPOCH).days * _DAY


def _utc_ns(value: Any, *, text: bool = False) -> int:
    if text:
        # IEM's runtime_utc, ftime_utc and obs_utc are UTC strings without a required suffix.
        if not isinstance(value, str) or not re.fullmatch(
            r"\d{4}-\d\d-\d\d[ T]\d\d:\d\d(?::\d\d)?(?:Z|\+00(?::?00)?)?", value
        ):
            raise ValueError("Invalid UTC weather timestamp")
        value = datetime.fromisoformat(value)
    elif type(value) is int:
        return value  # Already scaled to ns by a validated Arrow projection.
    elif not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ValueError("Expected an explicit UTC timestamp")
    return (_midnight(value.date()) + value.hour * _HOUR + value.minute * _MINUTE
            + value.second * 1_000_000_000 + value.microsecond * 1_000)


def _value(value: Any) -> Decimal:
    # The physical writers store temperatures as float32/float64 and use null for missing cells.
    if value is None:
        return Decimal("NaN")
    if type(value) not in (float, int, Decimal):
        raise ValueError("Expected a numeric weather observation")
    return Decimal(str(value))


def climate_day_bounds(day: date, *, standard_utc_offset_minutes: int) -> tuple[int, int]:
    if type(standard_utc_offset_minutes) is not int or not -1440 < standard_utc_offset_minutes < 1440:
        raise ValueError("A verified standard UTC offset is required")
    start = _midnight(day) - standard_utc_offset_minutes * _MINUTE
    return start, start + _DAY


@dataclass(frozen=True)
class AsosObservation:
    station: str
    valid_ns: int
    temp_f: Decimal
    received_ns: int | None = None
    receipt_verified: bool = False
    revision: str = ""


def normalize_asos(row: Mapping[str, Any]) -> AsosObservation:
    return AsosObservation(
        row["station"], _utc_ns(row["obs_utc"], text=True), _value(row["temp_f"]),
        row.get("received_ns"), row.get("receipt_verified", False), row.get("revision_id", ""),
    )


@dataclass(frozen=True)
class AsosWindow:
    mean_f: Decimal
    observations: tuple[AsosObservation, ...]


def asos_window_5m(
    observations: Iterable[AsosObservation], *, station: str, climate_start_ns: int,
    observation_end_ns: int, decision_ns: int,
) -> AsosWindow | None:
    first = observation_end_ns - 4 * _MINUTE
    if (not _identity(station) or observation_end_ns % _MINUTE or first < climate_start_ns
            or observation_end_ns >= climate_start_ns + _DAY or observation_end_ns > decision_ns):
        return None
    minutes: dict[int, AsosObservation] = {}
    for obs in observations:
        if (obs.station != station or not first <= obs.valid_ns <= observation_end_ns
                or obs.valid_ns % _MINUTE or obs.receipt_verified is not True
                or type(obs.received_ns) is not int or not obs.valid_ns <= obs.received_ns <= decision_ns
                or not _identity(obs.revision)):
            continue
        if not obs.temp_f.is_finite() or minutes.setdefault(obs.valid_ns, obs) != obs:
            return None
    if len(minutes) != 5:
        return None
    selected = tuple(minutes[t] for t in sorted(minutes))
    values = [obs.temp_f for obs in selected]
    with localcontext() as ctx:
        ctx.prec = max(v.adjusted() for v in values) - min(v.as_tuple().exponent for v in values) + 3
        return AsosWindow(sum(values, Decimal(0)) / 5, selected)


def trailing_asos_5m(
    observations: Iterable[AsosObservation], *, station: str, climate_start_ns: int,
    observation_end_ns: int, decision_ns: int,
) -> Decimal | None:
    window = asos_window_5m(observations, station=station, climate_start_ns=climate_start_ns,
                            observation_end_ns=observation_end_ns, decision_ns=decision_ns)
    return window.mean_f if window else None


@dataclass(frozen=True)
class CliReport:
    station: str
    climate_date: date
    variable: str
    value: Decimal
    product_id: str
    published_ns: int | None = None
    publication_verified: bool = False
    received_ns: int | None = None
    receipt_verified: bool = False


def normalize_cli(row: Mapping[str, Any], *, variable: str) -> CliReport:
    weather_columns(_CLI, variable)
    if row.get("revision_id", row["product_id"]) != row["product_id"]:
        raise ValueError("Receipt belongs to a different CLI product")
    return CliReport(
        row["station"], _date(row["valid_date"]), variable, _value(row[variable]), row["product_id"],
        row.get("published_ns"), row.get("publication_verified", False),
        row.get("received_ns"), row.get("receipt_verified", False),
    )


def cli_asof(
    reports: Iterable[CliReport], *, station: str, climate_date: date, climate_start_ns: int,
    variable: str, decision_ns: int,
) -> CliReport | None:
    """Decision features only. An eventual evaluation label does not prove availability."""
    if not _identity(station) or variable not in _VARIABLES[_CLI] or type(climate_start_ns) is not int:
        return None
    eligible: dict[str, CliReport] = {}
    for report in reports:
        if (report.station != station or report.climate_date != climate_date or report.variable != variable
                or not _identity(report.product_id) or not report.value.is_finite()
                or report.publication_verified is not True or report.receipt_verified is not True
                or type(report.published_ns) is not int or type(report.received_ns) is not int
                or not climate_start_ns <= report.published_ns <= report.received_ns <= decision_ns):
            continue
        if eligible.setdefault(report.product_id, report) != report:
            return None
    if not eligible:
        return None
    latest = max(r.published_ns for r in eligible.values())
    winners = [r for r in eligible.values() if r.published_ns == latest]
    return winners[0] if len(winners) == 1 else None


@dataclass(frozen=True)
class ForecastRow:
    source: str
    station: str
    model: str
    variable: str
    runtime_ns: int
    target_ns: int
    lead_ns: int
    revision: str
    value: Decimal
    published_ns: int | None = None
    publication_verified: bool = False
    received_ns: int | None = None
    receipt_verified: bool = False
    etag: str | None = None
    is_multipart: bool | None = None
    climate_date: date | None = None
    is_high: bool | None = None


def _nbm_date(target_ns: int, is_high: bool) -> date:
    day, clock = divmod(target_ns, _DAY)
    if type(is_high) is not bool or clock != (0 if is_high else 12 * _HOUR):
        raise ValueError("Inconsistent NBM guidance hour")
    return _EPOCH + timedelta(days=day - int(is_high))


def normalize_forecast(row: Mapping[str, Any], *, source: str, variable: str) -> ForecastRow:
    weather_columns(source, variable)
    if source not in (_HRRR, _NBM, _MOS):
        raise ValueError("Expected forecast source")
    runtime = _utc_ns(row["runtime_utc"], text=source == _MOS)
    revision = row.get("revision_id", "")
    climate_date = None
    if source == _MOS:
        model = row["model"]
        target = _utc_ns(row["ftime_utc"], text=True)
        published = row.get("published_ns")
        verified = row.get("publication_verified", False)
    else:
        model = _MODELS[source]
        target = _utc_ns(row["valid_utc"])
        hours = row["lead_hr" if source == _HRRR else "fhr"]
        if type(hours) is not int or target != runtime + hours * _HOUR:
            raise ValueError("Inconsistent forecast lead")
        # Both S3 writers supply Last-Modified for this specific lead object or bulletin.
        published = _utc_ns(row["published_utc"]) if row["published_utc"] is not None else None
        verified = published is not None
        if source == _NBM:
            revision = row.get("revision_id", row["etag"])
            climate_date = _date(row["climate_date"])
            if climate_date != _nbm_date(target, row["is_high"]):
                raise ValueError("Inconsistent NBM climate date")
    if target < runtime:
        raise ValueError("Negative forecast lead")
    return ForecastRow(
        source, row["station"], model, variable, runtime, target, target - runtime,
        revision, _value(row[variable]), published, verified,
        row.get("received_ns"), row.get("receipt_verified", False),
        row.get("etag"), row.get("is_multipart"), climate_date, row.get("is_high"),
    )


def availability_gap(row: ForecastRow, *, decision_ns: int) -> str | None:
    if (row.publication_verified is not True or type(row.published_ns) is not int
            or row.published_ns < row.runtime_ns):
        return "UNVERIFIED_PUBLICATION"
    if row.source == _NBM:
        if (row.is_multipart is not False or row.revision != row.etag
                or not isinstance(row.etag, str) or not re.fullmatch("[0-9a-fA-F]{32}", row.etag)):
            return "UNVERIFIED_PUBLICATION"
        try:
            if _nbm_date(row.target_ns, row.is_high) != row.climate_date:
                return "UNVERIFIED_AVAILABILITY"
        except ValueError:
            return "UNVERIFIED_AVAILABILITY"
    if (row.receipt_verified is not True or type(row.received_ns) is not int
            or row.received_ns < row.published_ns or not _identity(row.revision)):
        return "UNVERIFIED_RECEIPT"
    if (row.received_ns > decision_ns or row.source not in (_HRRR, _NBM, _MOS)
            or row.model != _MODELS.get(row.source, row.model) or not _identity(row.model)
            or not _identity(row.station) or row.variable not in _VARIABLES[row.source]
            or row.lead_ns < 0 or row.runtime_ns + row.lead_ns != row.target_ns
            or not row.value.is_finite()):
        return "UNVERIFIED_AVAILABILITY"
    return None


@dataclass(frozen=True)
class ForecastVintage:
    runtime_ns: int
    rows: tuple[ForecastRow, ...]


def forecast_asof(
    forecasts: Iterable[ForecastRow], *, station: str, model: str, variable: str,
    decision_ns: int, targets_ns: Sequence[int], expiry_ns: int,
) -> ForecastVintage | None:
    candidates = _forecast_vintages(
        forecasts, station=station, model=model, variable=variable,
        decision_ns=decision_ns, targets_ns=targets_ns, expiry_ns=expiry_ns,
    )
    return max(candidates, key=lambda v: (v.runtime_ns, v.rows[0].published_ns), default=None)


def _forecast_vintages(
    forecasts: Iterable[ForecastRow], *, station: str, model: str, variable: str,
    decision_ns: int, targets_ns: Sequence[int], expiry_ns: int,
) -> list[ForecastVintage]:
    targets = set(targets_ns)
    if (not targets or len(targets) != len(targets_ns)
            or max(targets) >= expiry_ns or decision_ns >= expiry_ns):
        return []
    # A bulletin's leads share a revision. HRRR leads are independently published objects.
    runs = defaultdict(dict)
    identities = {}
    for row in forecasts:
        if (row.station != station or row.model != model or row.variable != variable
                or row.target_ns not in targets or availability_gap(row, decision_ns=decision_ns) is not None):
            continue
        # Neither a duplicate release time nor a duplicate revision may disagree, in any input order.
        for identity in (row.revision, row.published_ns):
            if identities.setdefault((row.runtime_ns, row.target_ns, identity), row) != row:
                return []
        bulletin = row.revision if row.source == _NBM else None
        latest = runs[row.runtime_ns, bulletin]
        previous = latest.get(row.target_ns)
        if previous is None or previous.published_ns < row.published_ns:
            latest[row.target_ns] = row
    candidates = []
    for (issue, bulletin), latest in runs.items():
        if bulletin and len({row.published_ns for row in latest.values()}) != 1:
            return []
        if latest.keys() == targets:
            candidates.append(ForecastVintage(issue, tuple(latest[t] for t in targets_ns)))
    return candidates


@dataclass(frozen=True)
class ForecastSchedule:
    source: str
    model: str
    variable: str
    stations: tuple[str, ...]
    first_issue_ns: int
    last_issue_ns: int
    issue_step_ns: int
    required_leads_ns: tuple[int, ...]

    def __post_init__(self) -> None:
        weather_columns(self.source, self.variable)
        if (self.source not in (_HRRR, _NBM, _MOS) or not _identity(self.model)
                or self.model != _MODELS.get(self.source, self.model)
                or not _valid_stations(self.stations)
                or any(type(t) is not int for t in (self.first_issue_ns, self.last_issue_ns, self.issue_step_ns))
                or self.first_issue_ns > self.last_issue_ns or self.issue_step_ns <= 0
                or (self.last_issue_ns - self.first_issue_ns) % self.issue_step_ns
                or not isinstance(self.required_leads_ns, tuple) or not self.required_leads_ns
                or len(set(self.required_leads_ns)) != len(self.required_leads_ns)
                or any(type(t) is not int or t < 0 for t in self.required_leads_ns)):
            raise ValueError("Invalid forecast schedule")


@dataclass(frozen=True)
class CoverageGap:
    code: str
    station: str


def forecast_gaps(runs: Iterable[ForecastRow], *, schedule: ForecastSchedule) -> tuple[CoverageGap, ...]:
    """Compare distinct grid keys without expanding a potentially large absent interval."""
    start, end, step = schedule.first_issue_ns, schedule.last_issue_ns, schedule.issue_step_ns
    expected_count = 1 + (end - start) // step
    required = set(schedule.required_leads_ns)
    observed = {s: defaultdict(set) for s in schedule.stations}
    for row in runs:
        if (row.source == schedule.source and row.model == schedule.model and row.variable == schedule.variable
                and row.station in observed and start <= row.runtime_ns <= end):
            leads = observed[row.station][row.runtime_ns]
            if row.runtime_ns + row.lead_ns == row.target_ns and row.value.is_finite():
                leads.add(row.lead_ns)
    gaps = []
    for station, slots in observed.items():
        issues = sorted(t for t in slots if (t - start) % step == 0)
        if len(issues) != expected_count:
            strides = {b - a for a, b in zip(issues, issues[1:])}
            if len(issues) != len(slots) or (len(issues) >= 3 and len(strides) == 1 and step not in strides):
                code = "ISSUE_CADENCE_MISMATCH"
            elif issues and issues[-1] < end:
                code = "MODEL_ENDS_EARLY"
            else:
                code = "MISSING_ISSUE_SLOT"
            gaps.append(CoverageGap(code, station))
        if any(not required.issubset(slots[t]) for t in issues):
            gaps.append(CoverageGap("MISSING_TARGET_SLOT", station))
        if expected_count > 1 and not any(
            t >= start + (expected_count // 2) * step and required.issubset(slots[t]) for t in issues
        ):
            gaps.append(CoverageGap("INSUFFICIENT_SECOND_HALF_SUPPORT", station))
    return tuple(gaps)


@dataclass(frozen=True)
class WeatherRequirement:
    source: str
    variable: str
    stations: tuple[str, ...]
    decision_ns: int
    require_receipt: bool = True
    model: str | None = None
    first_issue_ns: int | None = None
    last_issue_ns: int | None = None
    issue_step_ns: int | None = None
    required_leads_ns: tuple[int, ...] = ()
    expiry_ns: int | None = None
    climate_date: str | None = None
    standard_utc_offset_minutes: int | None = None
    observation_end_ns: int | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> WeatherRequirement:
        if not isinstance(raw, dict):
            raise ValueError("Expected a weather requirement")
        doc = dict(raw)
        for key in ("stations", "required_leads_ns"):
            if key in doc:
                if not isinstance(doc[key], list):
                    raise ValueError("Expected an array")
                doc[key] = tuple(doc[key])
        return cls(**doc)

    @property
    def schedule(self) -> ForecastSchedule:
        return ForecastSchedule(
            self.source, self.model, self.variable, self.stations, self.first_issue_ns,
            self.last_issue_ns, self.issue_step_ns, self.required_leads_ns,
        )

    def __post_init__(self) -> None:
        weather_columns(self.source, self.variable)
        if (self.require_receipt is not True or type(self.decision_ns) is not int
                or not _valid_stations(self.stations)
                or not isinstance(self.required_leads_ns, tuple)):
            raise ValueError("Invalid weather requirement")
        if self.source in (_ASOS, _CLI):
            day = _date(self.climate_date)
            climate_day_bounds(day, standard_utc_offset_minutes=self.standard_utc_offset_minutes)
            if (self.required_leads_ns or any(x is not None for x in (
                    self.model, self.first_issue_ns, self.last_issue_ns, self.issue_step_ns, self.expiry_ns))):
                raise ValueError("Unexpected forecast schedule")
            if self.source == _ASOS and type(self.observation_end_ns) is not int:
                raise ValueError("Missing observation end")
            if self.source == _CLI and self.observation_end_ns is not None:
                raise ValueError("Unexpected observation end")
            return
        schedule = self.schedule
        if (type(self.expiry_ns) is not int or self.decision_ns >= self.expiry_ns
                or schedule.last_issue_ns + max(schedule.required_leads_ns) >= self.expiry_ns
                or self.climate_date is not None):
            raise ValueError("Invalid forecast expiry or date")
        if self.standard_utc_offset_minutes is not None or self.observation_end_ns is not None:
            raise ValueError("Unexpected observation window")


class NbmBulletins:
    """One publication per bulletin and a common eligible revision across stations and leads."""

    def __init__(self):
        self.published: dict[tuple[int, str], int] = {}
        self.revisions: dict[tuple[int, str, int], set[str]] = {}

    def publication_matches(self, row: ForecastRow, decision_ns: int) -> bool:
        if type(row.received_ns) is int and row.received_ns > decision_ns:
            return True
        if availability_gap(row, decision_ns=decision_ns) == "UNVERIFIED_PUBLICATION":
            return False
        return self.published.setdefault((row.runtime_ns, row.etag), row.published_ns) == row.published_ns

    def share_revision(self, candidates: Sequence[ForecastVintage], decision_ns: int) -> bool:
        row = candidates[0].rows[0]
        key = row.runtime_ns, row.variable, decision_ns
        revisions = {v.rows[0].revision for v in candidates}
        # A newer partial revision may coexist with a complete earlier one.
        common = self.revisions.setdefault(key, revisions)
        common.intersection_update(revisions)
        return bool(common)


def check_weather(
    rows: Iterable[Mapping[str, Any]], *, requirement: WeatherRequirement, start_ns: int, end_ns: int,
    bulletins: NbmBulletins | None = None,
) -> tuple[str, ...]:
    """Verify each scheduled issue independently within the registered half-open development interval."""
    req = requirement
    if not start_ns <= req.decision_ns < end_ns:
        return ("STAGE_REJECTED",)
    relevant = (row for row in rows if row["station"] in req.stations)
    if req.source in (_ASOS, _CLI):
        day = _date(req.climate_date)
        if not start_ns <= _midnight(day) < end_ns:
            return ("STAGE_REJECTED",)
        start, _ = climate_day_bounds(day, standard_utc_offset_minutes=req.standard_utc_offset_minutes)
        if req.source == _ASOS:
            if req.observation_end_ns - 4 * _MINUTE < start_ns or req.observation_end_ns >= end_ns:
                return ("STAGE_REJECTED",)
            observations = [obs for obs in map(normalize_asos, relevant)
                            if req.observation_end_ns - 4 * _MINUTE <= obs.valid_ns <= req.observation_end_ns]
            available = all(trailing_asos_5m(
                observations, station=s, climate_start_ns=start, observation_end_ns=req.observation_end_ns,
                decision_ns=req.decision_ns,
            ) is not None for s in req.stations)
        else:
            reports = [normalize_cli(row, variable=req.variable)
                       for row in relevant if row["valid_date"] == req.climate_date]
            available = all(cli_asof(
                reports, station=s, climate_date=day, climate_start_ns=start,
                variable=req.variable, decision_ns=req.decision_ns,
            ) is not None for s in req.stations)
        return () if available else ("UNVERIFIED_AVAILABILITY",)

    schedule = req.schedule
    lo, hi = schedule.first_issue_ns, schedule.last_issue_ns
    if lo < start_ns or hi + max(schedule.required_leads_ns) >= end_ns:
        return ("STAGE_REJECTED",)
    if req.source == _NBM and bulletins is None:
        bulletins = NbmBulletins()
    by_issue = defaultdict(list)
    other_leads = {}
    for raw in relevant:
        if req.source == _MOS and raw["model"] != req.model:
            continue
        row = normalize_forecast(raw, source=req.source, variable=req.variable)
        if not lo <= row.runtime_ns <= hi:
            continue
        if (req.source == _NBM and (row.runtime_ns - lo) % schedule.issue_step_ns == 0
                and not bulletins.publication_matches(row, req.decision_ns)):
            return ("UNVERIFIED_PUBLICATION",)
        if row.lead_ns not in schedule.required_leads_ns:
            # One other lead distinguishes an observed issue missing a target from a missing issue.
            other_leads.setdefault((row.station, row.runtime_ns), row)
            continue
        if row.climate_date is not None and not start_ns <= _midnight(row.climate_date) < end_ns:
            return ("STAGE_REJECTED",)
        by_issue[row.station, row.runtime_ns].append(row)
    runs = chain(chain.from_iterable(by_issue.values()), other_leads.values())
    gaps = forecast_gaps(runs, schedule=schedule)
    if gaps:
        return tuple(sorted({gap.code for gap in gaps}))
    errors = set()
    for (station, issue), group in by_issue.items():
        if (issue - lo) % schedule.issue_step_ns:
            continue
        candidates = _forecast_vintages(
            group, station=station, model=req.model, variable=req.variable, decision_ns=req.decision_ns,
            targets_ns=tuple(issue + lead for lead in schedule.required_leads_ns), expiry_ns=req.expiry_ns,
        )
        if not candidates:
            reasons = {availability_gap(r, decision_ns=req.decision_ns) for r in group}
            errors.update((reasons - {None}) or {"UNVERIFIED_AVAILABILITY"})
        elif req.source == _NBM and not bulletins.share_revision(candidates, req.decision_ns):
            errors.add("UNVERIFIED_AVAILABILITY")
    return tuple(sorted(errors))
