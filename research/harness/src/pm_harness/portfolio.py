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
    d = val if isinstance(val, Decimal) else Decimal(str(val))
    if not d.is_finite():
        raise ValueError(f"Non-finite Decimal value: {val!r}")
    return d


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
      - `binary_entry`: `ts_ns`, `debit_usd`, `fee_usd`, optional `event_id` (accumulates cumulative event debit!)
      - `binary_settle`: `ts_ns`, `released_collateral_usd`, `payout_usd`
      - `perp_entry`: `ts_ns`, `collateral_usd`, `notional_usd`, `fee_usd`, optional `position_id`, `event_id`
      - `perp_mark`: `ts_ns`, `unrealized_pnl_usd`, optional `notional_usd`, `position_id` (checks EACH isolated position!)
      - `perp_funding`: `ts_ns`, `cashflow_usd`, optional `position_id`
      - `perp_exit`: `ts_ns`, `released_collateral_usd`, `realized_pnl_usd`, `fee_usd`, optional `position_id`,
                     `closed_notional_usd` / `remaining_notional_usd` (preserves residual exposure on partial exits!)

    Halts immediately as infeasible on the FIRST cash insolvency, isolated maintenance-margin breach,
    or budget cap violation.
    """
    init_cash = _d(initial_cash_usd)
    maint = _d(maintenance_margin_ratio)
    ev_cap = _d(max_event_debit_usd) if max_event_debit_usd is not None else None
    sim_cap = _d(max_simultaneous_collateral_usd) if max_simultaneous_collateral_usd is not None else None

    cash = init_cash
    locked_binary = ZERO
    # Per-position isolated margin ledger: position_id -> {collateral, notional, unrealized}
    perp_positions: dict[str, dict[str, Decimal]] = {}
    # Cumulative entry debit per event_id (prevents splitting an order across multiple entries to bypass ev_cap)
    event_debits: dict[str, Decimal] = {}

    min_cash = cash
    min_margin_ratio: Decimal | None = None
    peak_collat = ZERO
    collat_dollar_hours = ZERO
    prev_ts_ns: int | None = None
    breached_event_cap = False
    failure_reason: str | None = None

    def _perp_totals() -> tuple[Decimal, Decimal]:
        c_tot = sum((p["collateral"] for p in perp_positions.values()), ZERO)
        u_tot = sum((p["unrealized"] for p in perp_positions.values()), ZERO)
        return c_tot, u_tot

    for idx, ev in enumerate(events):
        ts_ns = int(ev["ts_ns"])
        if prev_ts_ns is not None:
            if ts_ns < prev_ts_ns:
                raise ValueError(f"Non-monotonic ts_ns at event {idx}: {ts_ns} < {prev_ts_ns}")
            dt_hours = Decimal(ts_ns - prev_ts_ns) / Decimal(3_600_000_000_000)
            p_collat, _ = _perp_totals()
            collat_dollar_hours += (locked_binary + p_collat) * dt_hours
        prev_ts_ns = ts_ns

        kind = ev["kind"]
        if kind == "binary_entry":
            debit = _d(ev["debit_usd"])
            fee = _d(ev.get("fee_usd", ZERO))
            if debit < ZERO or fee < ZERO:
                raise ValueError(f"event {idx}: negative binary entry debit/fee")
            total = debit + fee
            ev_key = str(ev["event_id"]) if ev.get("event_id") is not None else f"__idx_{idx}"
            cum_ev_debit = event_debits.get(ev_key, ZERO) + total
            event_debits[ev_key] = cum_ev_debit
            if ev_cap is not None and cum_ev_debit > ev_cap:
                breached_event_cap = True
                failure_reason = f"event {idx}: cumulative event {ev_key!r} debit ${cum_ev_debit} exceeds tier max_event_debit ${ev_cap}"
                break
            cash -= total
            locked_binary += debit
        elif kind == "binary_settle":
            rel = _d(ev["released_collateral_usd"])
            pay = _d(ev["payout_usd"])
            if rel < ZERO or rel > locked_binary:
                raise ValueError(f"event {idx}: released binary collateral ${rel} exceeds locked ${locked_binary}")
            locked_binary -= rel
            cash += pay
        elif kind == "perp_entry":
            collat = _d(ev["collateral_usd"])
            notional = _d(ev["notional_usd"])
            fee = _d(ev.get("fee_usd", ZERO))
            if collat <= ZERO or notional <= ZERO or fee < ZERO:
                raise ValueError(f"event {idx}: invalid perp_entry amounts")
            ev_key = str(ev["event_id"]) if ev.get("event_id") is not None else f"__idx_{idx}"
            cum_ev_debit = event_debits.get(ev_key, ZERO) + collat + fee
            event_debits[ev_key] = cum_ev_debit
            if ev_cap is not None and cum_ev_debit > ev_cap:
                breached_event_cap = True
                failure_reason = f"event {idx}: cumulative event {ev_key!r} debit ${cum_ev_debit} exceeds max_event_debit ${ev_cap}"
                break
            pid = str(ev.get("position_id", "default"))
            pos = perp_positions.setdefault(pid, {"collateral": ZERO, "notional": ZERO, "unrealized": ZERO})
            cash -= collat + fee
            pos["collateral"] += collat
            pos["notional"] += notional
        elif kind == "perp_mark":
            pid = str(ev.get("position_id", "default"))
            if pid not in perp_positions:
                raise ValueError(f"event {idx}: perp_mark for unknown position_id={pid!r}")
            pos = perp_positions[pid]
            pos["unrealized"] = _d(ev["unrealized_pnl_usd"])
            if "notional_usd" in ev:
                n_val = _d(ev["notional_usd"])
                if n_val < ZERO:
                    raise ValueError(f"event {idx}: negative notional_usd")
                pos["notional"] = n_val
        elif kind == "perp_funding":
            cf = _d(ev["cashflow_usd"])
            if "position_id" in ev and ev["position_id"] is not None:
                pid = str(ev["position_id"])
                pos = perp_positions.get(pid)
                if pos is not None and pos["collateral"] > ZERO:
                    pos["collateral"] += cf
                else:
                    cash += cf
            elif len(perp_positions) == 1:
                only_pos = next(iter(perp_positions.values()))
                if only_pos["collateral"] > ZERO:
                    only_pos["collateral"] += cf
                else:
                    cash += cf
            elif len(perp_positions) > 1:
                raise ValueError(
                    f"event {idx}: perp_funding requires explicit position_id when {len(perp_positions)} isolated positions are open"
                )
            else:
                cash += cf
        elif kind == "perp_exit":
            pid = str(ev.get("position_id", "default"))
            if pid not in perp_positions:
                raise ValueError(f"event {idx}: perp_exit for unknown position_id={pid!r}")
            pos = perp_positions[pid]
            rel = _d(ev["released_collateral_usd"])
            rpnl = _d(ev["realized_pnl_usd"])
            fee = _d(ev.get("fee_usd", ZERO))
            if rel < ZERO or fee < ZERO or rel > pos["collateral"]:
                raise ValueError(
                    f"event {idx}: released collateral ${rel} invalid for position {pid!r} (recorded ${pos['collateral']})"
                )
            prev_collat = pos["collateral"]
            prev_notional = pos["notional"]
            rem_collat = prev_collat - rel
            if "remaining_notional_usd" in ev:
                rem_notional = _d(ev["remaining_notional_usd"])
                if rem_notional < ZERO or rem_notional > prev_notional:
                    raise ValueError(f"event {idx}: invalid remaining_notional_usd ${rem_notional}")
            elif "closed_notional_usd" in ev:
                closed_n = _d(ev["closed_notional_usd"])
                if closed_n < ZERO or closed_n > prev_notional:
                    raise ValueError(f"event {idx}: closed_notional_usd ${closed_n} exceeds position notional ${prev_notional}")
                rem_notional = prev_notional - closed_n
            elif rem_collat == ZERO:
                rem_notional = ZERO
            else:
                # Proportional residual notional on partial exit so maintenance margin checks remain active.
                rem_notional = (prev_notional * rem_collat) / prev_collat
            pos["collateral"] = rem_collat
            pos["notional"] = rem_notional
            if rem_notional == ZERO:
                pos["unrealized"] = ZERO
                if rem_collat == ZERO:
                    perp_positions.pop(pid, None)
            elif "remaining_unrealized_pnl_usd" in ev:
                pos["unrealized"] = _d(ev["remaining_unrealized_pnl_usd"])
            else:
                # Scale remaining unrealized PnL by remaining notional exposure fraction (NOT released collateral!).
                pos["unrealized"] = (pos["unrealized"] * rem_notional) / prev_notional if prev_notional > ZERO else ZERO
            cash += rel + rpnl - fee
        else:
            raise ValueError(f"Unknown capital event kind: {kind!r}")

        p_collat, p_unreal = _perp_totals()
        active_collat = locked_binary + p_collat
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
        # Isolated maintenance margin check per position independently (never pool across isolated positions!)
        for pid, pos in perp_positions.items():
            if pos["notional"] > ZERO:
                pos_eq = pos["collateral"] + pos["unrealized"]
                m_ratio = pos_eq / pos["notional"]
                if min_margin_ratio is None or m_ratio < min_margin_ratio:
                    min_margin_ratio = m_ratio
                if pos_eq <= ZERO or m_ratio < maint:
                    failure_reason = (
                        f"event {idx}: isolated perp margin breach on {pid!r} "
                        f"(equity=${pos_eq}, notional=${pos['notional']}, ratio={m_ratio:.4f} < {maint})"
                    )
                    break
        if failure_reason is not None:
            break

    p_collat_f, p_unreal_f = _perp_totals()
    final_eq = cash + locked_binary + p_collat_f + p_unreal_f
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
        if not all(math.isfinite(v) for v in (b0, b1, c0, c1)):
            raise ValueError("Daily wealth values must be finite")
        if min(b0, b1, c0, c1) <= 0.0:
            raise ValueError("Daily wealth values must remain strictly positive")
        diffs.append(math.log(c1 / c0) - math.log(b1 / b0))
    return sum(diffs) / len(diffs)
