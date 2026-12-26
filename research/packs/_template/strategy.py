"""Template causal strategy pack for prediction-markets offline research."""
from __future__ import annotations

from decimal import Decimal
from typing import Any, Sequence

PACK_META = {
    "pack_id": "_template",
    "mechanism_key": "template_placeholder",
    "family": "weather_emos",
    "venue": "kalshi_events",
    "asset_class": "weather",
    "mode": "taker",
    "aum_tier": "tier0",
}

# At most 2 monotonic free parameters / <= 6 pre-registered arms.
PARAM_GRID: list[dict[str, Any]] = [
    {"min_edge_cents": "2.0", "quote_size": 10},
]


def generate_signals(
    stream: Sequence[dict[str, Any]],
    params: dict[str, Any],
) -> list[dict[str, Any]]:
    """Pure causal signal emitter using strictly ts_recv_ns <= decision_ts_ns.

    Each input event carries at minimum `ts_recv_ns`, `market_id`, `best_bid`, `best_ask`, and
    optional `fair_prob` as exact Decimal-parseable strings. Never inspect future elements of `stream`.
    """
    min_edge = Decimal(str(params["min_edge_cents"])) / Decimal("100")
    size = int(params["quote_size"])
    signals: list[dict[str, Any]] = []
    for ev in stream:
        fair_raw = ev.get("fair_prob")
        ask_raw = ev.get("best_ask")
        if fair_raw is None or ask_raw is None:
            continue
        fair = Decimal(str(fair_raw))
        ask = Decimal(str(ask_raw))
        if fair - ask >= min_edge:
            signals.append({
                "decision_ts_ns": int(ev["ts_recv_ns"]),
                "market_id": ev["market_id"],
                "side": "buy_yes",
                "limit_price": str(ask),
                "size": size,
            })
    return signals
