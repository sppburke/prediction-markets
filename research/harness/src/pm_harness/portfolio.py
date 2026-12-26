"""Account-level exact-Decimal capital, isolated-margin survival, velocity, and incremental log-growth replay."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math
from typing import Any, Sequence

ZERO = Decimal("0")


def _d(val: Decimal | str | int) -> Decimal:
    if isinstance(val, float):
        raise TypeError("Pass Decimal, str, or int to portfolio replay (never float)")
    return val if isinstance(val, Decimal) else Decimal(str(val))


@dataclass(frozen=True)
class CapitalReplayResult:
    feasible: bool
    failure_reason: str | None
    initial_cash_usd: Decimal
    final_equity_usd: Decimal
    min_cash_usd: Decimal
    min_margin_ratio: Decimal | None
    peak_collateral_usd: Decimal
    collateral_dollar_hours: Decimal
    net_profit_usd: Decimal
    capital_velocity_per_dollar_hour: Decimal
    breached_event_cap: bool


def replay_capital(
    events: Sequence[dict[str, Any]],
    *,
    initial_cash_usd: Decimal | str,
    maintenance_margin_ratio: Decimal | str = Decimal("0.20"),
    max_event_debit_usd: Decimal | str | None = None,
    max_simultaneous_collateral_usd: Decimal | str | None = None,
) -> CapitalReplayResult:
    """Replay ordered account-level cash, collateral, settlement, funding, and isolated-perp mark events.

    Supported event `kind`:
      - `binary_entry`: `ts_ns`, `debit_usd`, `fee_usd` (checks max_event_debit_usd & cash >= 0)
      - `binary_settle`: `ts_ns`, `released_collateral_usd`, `payout_usd`
      - `perp_entry`: `ts_ns`, `collateral_usd`, `notional_usd`, `fee_usd`
      - `perp_mark`: `ts_ns`, `unrealized_pnl_usd`, `notional_usd` (fails on maintenance margin breach!)
      - `perp_funding`: `ts_ns`, `cashflow_usd` (positive = credit, negative = debit)
      - `perp_exit`: `ts_ns`, `released_collateral_usd`, `realized_pnl_usd`, `fee_usd`

    Halts immediately as infeasible on the FIRST cash insolvency, maintenance-margin breach, or
    budget cap violation (preventing r30-style post-insolvency returns and r10-style oversized pilots).
    """
    init_cash = _d(initial_cash_usd)
    maint = _d(maintenance_margin_ratio)
    ev_cap = _d(max_event_debit_usd) if max_event_debit_usd is not None else None
    sim_cap = _d(max_simultaneous_collateral_usd) if max_simultaneous_collateral_usd is not None else None

    cash = init_cash
    locked_binary = ZERO
    perp_collateral = ZERO
    perp_unrealized = ZERO
    perp_notional = ZERO

    min_cash = cash
    min_margin_ratio: Decimal | None = None
    peak_collat = ZERO
    collat_dollar_hours = ZERO
    prev_ts_ns: int | None = None
    breached_event_cap = False
    failure_reason: str | None = None

    for idx, ev in enumerate(events):
        ts_ns = int(ev["ts_ns"])
        if prev_ts_ns is not None:
            if ts_ns < prev_ts_ns:
                raise ValueError(f"Non-monotonic ts_ns at event {idx}: {ts_ns} < {prev_ts_ns}")
            dt_hours = Decimal(ts_ns - prev_ts_ns) / Decimal(3_600_000_000_000)
            collat_dollar_hours += (locked_binary + perp_collateral) * dt_hours
        prev_ts_ns = ts_ns

        kind = ev["kind"]
        if kind == "binary_entry":
            debit = _d(ev["debit_usd"])
            fee = _d(ev.get("fee_usd", ZERO))
            total = debit + fee
            if ev_cap is not None and total > ev_cap:
                breached_event_cap = True
                failure_reason = f"event {idx}: debit ${total} exceeds tier max_event_debit ${ev_cap}"
                break
            cash -= total
            locked_binary += debit
        elif kind == "binary_settle":
            rel = _d(ev["released_collateral_usd"])
            pay = _d(ev["payout_usd"])
            locked_binary = max(ZERO, locked_binary - rel)
            cash += pay
        elif kind == "perp_entry":
            collat = _d(ev["collateral_usd"])
            notional = _d(ev["notional_usd"])
            fee = _d(ev.get("fee_usd", ZERO))
            if ev_cap is not None and (collat + fee) > ev_cap:
                breached_event_cap = True
                failure_reason = f"event {idx}: perp entry ${collat + fee} exceeds max_event_debit ${ev_cap}"
                break
            cash -= collat + fee
            perp_collateral += collat
            perp_notional += notional
        elif kind == "perp_mark":
            perp_unrealized = _d(ev["unrealized_pnl_usd"])
            if "notional_usd" in ev:
                perp_notional = _d(ev["notional_usd"])
        elif kind == "perp_funding":
            cf = _d(ev["cashflow_usd"])
            if perp_collateral > ZERO:
                perp_collateral += cf
            else:
                cash += cf
        elif kind == "perp_exit":
            rel = _d(ev["released_collateral_usd"])
            rpnl = _d(ev["realized_pnl_usd"])
            fee = _d(ev.get("fee_usd", ZERO))
            perp_collateral = max(ZERO, perp_collateral - rel)
            perp_unrealized = ZERO
            perp_notional = ZERO
            cash += rel + rpnl - fee
        else:
            raise ValueError(f"Unknown capital event kind: {kind!r}")

        active_collat = locked_binary + perp_collateral
        if active_collat > peak_collat:
            peak_collat = active_collat
        if cash < min_cash:
            min_cash = cash

        if sim_cap is not None and active_collat > sim_cap:
            failure_reason = f"event {idx}: active collateral ${active_collat} exceeds cap ${sim_cap}"
            break
        if cash < ZERO:
            failure_reason = f"event {idx}: available cash fell negative (${cash})"
            break
        if perp_notional > ZERO:
            perp_eq = perp_collateral + perp_unrealized
            m_ratio = perp_eq / perp_notional
            if min_margin_ratio is None or m_ratio < min_margin_ratio:
                min_margin_ratio = m_ratio
            if perp_eq <= ZERO or m_ratio < maint:
                failure_reason = (
                    f"event {idx}: isolated perp margin breach (equity=${perp_eq}, ratio={m_ratio:.4f} < {maint})"
                )
                break

    final_eq = cash + locked_binary + perp_collateral + perp_unrealized
    net_profit = final_eq - init_cash
    velocity = (net_profit / collat_dollar_hours) if collat_dollar_hours > ZERO else ZERO
    return CapitalReplayResult(
        feasible=failure_reason is None,
        failure_reason=failure_reason,
        initial_cash_usd=init_cash,
        final_equity_usd=final_eq,
        min_cash_usd=min_cash,
        min_margin_ratio=min_margin_ratio,
        peak_collateral_usd=peak_collat,
        collateral_dollar_hours=collat_dollar_hours,
        net_profit_usd=net_profit,
        capital_velocity_per_dollar_hour=velocity,
        breached_event_cap=breached_event_cap,
    )


def incremental_log_growth(
    baseline_daily_wealth: Sequence[float],
    combined_daily_wealth: Sequence[float],
) -> float:
    """Matched-day incremental portfolio log-growth: Delta g = mean(log(W_comb_d/W_comb_{d-1}) - log(W_base_d/W_base_{d-1}))."""
    if len(baseline_daily_wealth) != len(combined_daily_wealth) or len(baseline_daily_wealth) < 2:
        raise ValueError("Need at least 2 matched daily wealth points")
    diffs: list[float] = []
    for i in range(1, len(baseline_daily_wealth)):
        b0, b1 = float(baseline_daily_wealth[i - 1]), float(baseline_daily_wealth[i])
        c0, c1 = float(combined_daily_wealth[i - 1]), float(combined_daily_wealth[i])
        if min(b0, b1, c0, c1) <= 0.0:
            raise ValueError("Daily wealth values must remain strictly positive")
        diffs.append(math.log(c1 / c0) - math.log(b1 / b0))
    return sum(diffs) / len(diffs)
