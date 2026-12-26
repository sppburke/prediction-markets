"""Exact Decimal venue fee, settlement-clock, arb, impact-capacity, markout, and CUSUM math."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP
import math
from typing import Any, Sequence

CENT = Decimal("0.01")
TENTH_MIL = Decimal("0.0001")
BPS_DIV = Decimal("10000")

MARKOUT_CEILINGS_USD = {
    "100ms": Decimal("0.0025"),
    "1s": Decimal("0.0035"),
    "5s": Decimal("0.0045"),
}


def _d(val: Decimal | str | int) -> Decimal:
    if isinstance(val, float):
        raise TypeError("Pass Decimal, str, or int for exact financial arithmetic (never float)")
    return val if isinstance(val, Decimal) else Decimal(str(val))


def _ceil_to_step(amount: Decimal, step: Decimal) -> Decimal:
    if amount <= 0:
        return Decimal("0")
    units = (amount / step).to_integral_value(rounding=ROUND_CEILING)
    return units * step


def kalshi_event_fee(
    contracts: Decimal | int | str,
    price: Decimal | str,
    *,
    role: str = "taker",
    series_type: str = "standard",
    fee_multiplier: Decimal | str | int = Decimal("1"),
) -> Decimal:
    """Kalshi event contract fee in USD, rounded up to the next cent per order (supports fractional sizes)."""
    c = _d(contracts)
    if c <= 0:
        raise ValueError("contracts must be positive")
    p = _d(price)
    if not (Decimal("0") < p < Decimal("1")):
        raise ValueError(f"binary price must lie strictly in (0, 1), got {p}")
    mult = _d(fee_multiplier)
    if mult <= 0:
        raise ValueError(f"fee_multiplier must be positive, got {mult}")

    if role == "taker":
        coeff = Decimal("0.035") if series_type == "index" else Decimal("0.07")
        return _ceil_to_step(coeff * mult * c * p * (Decimal("1") - p), CENT)
    if role == "maker":
        if series_type == "standard":
            return Decimal("0")
        if series_type == "maker_fee":
            return _ceil_to_step(Decimal("0.0175") * mult * c * p * (Decimal("1") - p), CENT)
        if series_type == "combo":
            return _ceil_to_step(Decimal("0.00875") * mult * c, CENT)
    raise ValueError(f"Unsupported role={role!r} / series_type={series_type!r}")


def resolve_kalshi_event_fee(
    contracts: Decimal | int | str,
    price: Decimal | str,
    *,
    role: str,
    fee_type: str | None,
    fee_multiplier: Decimal | str | int | None,
) -> Decimal:
    """Resolve Kalshi fee strictly from contract-level markets metadata (`fee_type`, `fee_multiplier`).

    Fails closed when metadata is missing or unsupported instead of assuming zero maker fees.
    """
    if not fee_type or not isinstance(fee_type, str):
        raise ValueError("Missing Kalshi fee_type metadata; refusing to guess fee schedule")
    if fee_multiplier is None:
        raise ValueError("Missing Kalshi fee_multiplier metadata; refusing to guess multiplier")
    norm = fee_type.strip().lower()
    mapping = {
        "quadratic": "standard",
        "quadratic_with_maker_fees": "maker_fee",
        "index": "index",
        "combo": "combo",
    }
    if norm not in mapping:
        raise ValueError(f"Unsupported Kalshi fee_type metadata: {fee_type!r}")
    return kalshi_event_fee(
        contracts,
        price,
        role=role,
        series_type=mapping[norm],
        fee_multiplier=fee_multiplier,
    )


def polymarket_us_fee(
    contracts: Decimal | int | str,
    price: Decimal | str,
    *,
    role: str = "taker",
    is_combo: bool = False,
) -> Decimal:
    """Polymarket US post-Dec-31, 2026 standard zero-promo fee in USD."""
    c = _d(contracts)
    if c <= 0:
        raise ValueError("contracts must be positive")
    p = _d(price)
    if not (Decimal("0") < p < Decimal("1")):
        raise ValueError(f"binary price must lie strictly in (0, 1), got {p}")
    if role == "maker":
        if is_combo:
            return _ceil_to_step(Decimal("0.0075") * c, TENTH_MIL)
        return Decimal("0")
    if role == "taker":
        return _ceil_to_step(Decimal("0.07") * c * p * (Decimal("1") - p), TENTH_MIL)
    raise ValueError(f"Unsupported role={role!r}")


def kalshi_perp_fee(
    notional_usd: Decimal | str,
    *,
    asset_class: str = "metals_indices",
    role: str = "maker",
    unlocked_zero_maker: bool = False,
) -> Decimal:
    """Kalshi Perpetuals fee in USD (0 bp maker unlocks at $10M rolling 30d combined volume)."""
    notional = _d(notional_usd)
    if notional <= 0:
        raise ValueError("notional_usd must be positive")
    if role == "maker" and unlocked_zero_maker:
        return Decimal("0")
    rates_bps = {
        ("metals_indices", "taker"): Decimal("0.72"),
        ("metals_indices", "maker"): Decimal("0.12"),
        ("fx", "taker"): Decimal("1.68"),
        ("fx", "maker"): Decimal("0.28"),
    }
    key = (asset_class, role)
    if key not in rates_bps:
        raise ValueError(f"Unsupported perp fee schedule: {key}")
    return (notional * rates_bps[key] / BPS_DIV).quantize(TENTH_MIL, rounding=ROUND_HALF_UP)


def cryptocom_spot_fee(
    notional_usd: Decimal | str,
    *,
    vip_tier: int = 0,
    role: str = "maker",
) -> Decimal:
    """Crypto.com Exchange US spot fee in USD (VIP 0: 25/50 bp; VIP 1: 6.5 bp; VIP 2: 0 bp maker)."""
    notional = _d(notional_usd)
    if notional <= 0:
        raise ValueError("notional_usd must be positive")
    table = {
        (0, "maker"): Decimal("25.0"),
        (0, "taker"): Decimal("50.0"),
        (1, "maker"): Decimal("6.5"),
        (1, "taker"): Decimal("25.0"),
        (2, "maker"): Decimal("0.0"),
        (2, "taker"): Decimal("15.0"),
    }
    if (vip_tier, role) not in table:
        raise ValueError(f"Unsupported Crypto.com US tier={vip_tier}, role={role!r}")
    return (notional * table[(vip_tier, role)] / BPS_DIV).quantize(TENTH_MIL, rounding=ROUND_HALF_UP)


def settlement_averaging_mean(
    ticks: Sequence[tuple[int, Decimal]],
    expiry_unix_s: int,
    *,
    venue: str,
    require_complete: bool = False,
) -> Decimal:
    """Exact 60-second settlement averaging index for Kalshi and Polymarket US.

    Empirical Kalshi settlement parity audit (r11: 3,666/3,666 exact matches vs 508/3,666 on
    [T-59, T] and 844/3,666 on 61 inclusive prints) established that CF Benchmarks BRTI 1-second
    samples use the 60 half-open second labels `[T-60, T-1]`. Pass `require_complete=True` to
    reject incomplete windows with missing or duplicate second ticks.
    """
    if venue not in ("kalshi", "polymarket_us"):
        raise ValueError(f"Unsupported averaging venue: {venue!r}")
    lo, hi_inc = expiry_unix_s - 60, expiry_unix_s - 1
    in_window = [(ts, price) for ts, price in ticks if lo <= ts <= hi_inc]
    if not in_window:
        raise ValueError(f"No ticks in averaging window [{lo}, {hi_inc}] for venue={venue}")
    if require_complete:
        seen_ts = {ts for ts, _ in in_window}
        if len(in_window) != 60 or len(seen_ts) != 60:
            raise ValueError(
                f"Incomplete 60s averaging window [{lo}, {hi_inc}] for venue={venue}: "
                f"{len(seen_ts)} unique seconds ({len(in_window)} rows)"
            )
    vals = [price for _, price in in_window]
    return sum(vals, Decimal("0")) / Decimal(len(vals))


def dutch_book_net_edge(
    ask_prices: Sequence[Decimal | str],
    *,
    venue: str = "kalshi",
    role: str = "taker",
    contracts: int = 1,
) -> Decimal:
    """Net USD profit per contract basket for mutually exclusive exhaustive outcomes (payout = $1)."""
    if len(ask_prices) < 2:
        raise ValueError("Dutch-book basket requires at least 2 mutually exclusive legs")
    prices = [_d(p) for p in ask_prices]
    gross_cost = sum(prices, Decimal("0")) * Decimal(contracts)
    if venue in ("kalshi", "kalshi_events"):
        fee_fn = kalshi_event_fee
    elif venue == "polymarket_us":
        fee_fn = polymarket_us_fee
    else:
        raise ValueError(f"Unsupported Dutch-book venue: {venue!r}")
    total_fees = sum((fee_fn(contracts, p, role=role) for p in prices), Decimal("0"))
    return Decimal(contracts) - gross_cost - total_fees


def evaluate_equivalence_certificate(
    cert: dict[str, Any],
    *,
    now_utc: datetime | None = None,
) -> tuple[str, list[str]]:
    """Evaluate a cross-venue Equivalence Certificate -> ('MATCH' | 'MISMATCH' | 'UNKNOWN', reasons)."""
    required = {
        "certificate_id",
        "venue_a",
        "venue_b",
        "market_a",
        "market_b",
        "underlying_oracle",
        "averaging_window_match",
        "tie_void_forfeit_match",
        "verified_by",
        "expires_utc",
    }
    missing = sorted(required - set(cert.keys()))
    if missing:
        return "UNKNOWN", [f"missing fields: {', '.join(missing)}"]
    if cert["venue_a"] == cert["venue_b"]:
        return "MISMATCH", ["venue_a and venue_b must be distinct venues"]

    reasons: list[str] = []
    if cert["averaging_window_match"] is False:
        reasons.append("averaging_window_match is False")
    elif cert["averaging_window_match"] is not True:
        return "UNKNOWN", ["averaging_window_match is not verified boolean"]
    if cert["tie_void_forfeit_match"] is False:
        reasons.append("tie_void_forfeit_match is False")
    elif cert["tie_void_forfeit_match"] is not True:
        return "UNKNOWN", ["tie_void_forfeit_match is not verified boolean"]
    if reasons:
        return "MISMATCH", reasons

    try:
        exp_str = str(cert["expires_utc"]).replace("Z", "+00:00")
        exp_dt = datetime.fromisoformat(exp_str)
        if exp_dt.tzinfo is None:
            exp_dt = exp_dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return "UNKNOWN", [f"invalid expires_utc: {cert['expires_utc']!r}"]
    if now_utc is not None and exp_dt <= now_utc:
        return "MISMATCH", [f"certificate expired at {cert['expires_utc']}"]
    return "MATCH", []


def validate_equivalence_certificate(cert: dict[str, Any], *, now_utc: datetime | None = None) -> None:
    """Require signed MATCH Equivalence Certificate before any cross-venue basis arbitrage."""
    status, reasons = evaluate_equivalence_certificate(cert, now_utc=now_utc)
    if status != "MATCH":
        raise ValueError(f"Equivalence Certificate blocked ({status}): {'; '.join(reasons)}")


@dataclass(frozen=True)
class CapacityEstimate:
    breakeven_q_usd: float
    marginal_sharpe_cliff_usd: float
    peak_profit_q_usd: float
    peak_profit_per_day_usd: float


def sqrt_impact_capacity(
    edge_frac: float,
    daily_vol_frac: float,
    daily_volume_usd: float,
    *,
    y_const: float = 0.5,
) -> CapacityEstimate:
    """Square-root impact law: DeltaP = Y * sigma * sqrt(Q / V).

    Marginal Sharpe halves at Q = (1/9) * Q_be; total dollar profit peaks at Q = (4/9) * Q_be.
    """
    if edge_frac <= 0 or daily_vol_frac <= 0 or daily_volume_usd <= 0 or y_const <= 0:
        return CapacityEstimate(0.0, 0.0, 0.0, 0.0)
    q_be = daily_volume_usd * (edge_frac / (y_const * daily_vol_frac)) ** 2
    q_cliff = q_be / 9.0
    q_peak = (4.0 / 9.0) * q_be
    peak_profit = q_peak * (edge_frac / 3.0)
    return CapacityEstimate(q_be, q_cliff, q_peak, peak_profit)


def check_markout_ceilings(
    markouts_usd: dict[str, Decimal | str],
    *,
    coverage_counts: dict[str, tuple[int, int]] | None = None,
    min_coverage_frac: float = 0.80,
) -> tuple[bool, list[str]]:
    """Verify adverse-selection markouts stay under Week-1 ceilings with optional observation coverage."""
    breaches: list[str] = []
    for horizon, ceiling in MARKOUT_CEILINGS_USD.items():
        if horizon not in markouts_usd:
            breaches.append(f"missing {horizon} markout")
            continue
        obs = _d(markouts_usd[horizon])
        if obs > ceiling:
            breaches.append(f"{horizon} markout ${obs} > ceiling ${ceiling}")
        if coverage_counts is not None:
            pair = coverage_counts.get(horizon)
            if pair is None or pair[1] <= 0 or (pair[0] / pair[1]) < min_coverage_frac:
                breaches.append(f"{horizon} markout coverage insufficient: {pair}")
    return len(breaches) == 0, breaches


def page_cusum_shelve(
    realized_edges: Sequence[float],
    expected_edge: float,
    *,
    slack: float,
    threshold: float,
) -> tuple[bool, int | None, float]:
    """Resetting downward Page-CUSUM drift detector for live auto-shelving."""
    if slack < 0 or threshold <= 0:
        raise ValueError("slack must be >= 0 and threshold must be > 0")
    s = 0.0
    max_s = 0.0
    trigger_idx: int | None = None
    for i, r in enumerate(realized_edges):
        if not math.isfinite(r):
            raise ValueError(f"Non-finite edge at index {i}")
        s = max(0.0, s + (expected_edge - r - slack))
        if s > max_s:
            max_s = s
        if s >= threshold and trigger_idx is None:
            trigger_idx = i
    return trigger_idx is not None, trigger_idx, max_s
