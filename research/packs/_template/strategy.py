"""Template causal strategy pack for prediction-markets offline research."""
from __future__ import annotations

from typing import Any, Sequence

PACK_META = {
    "pack_id": "_template",
    "mechanism_key": "template_placeholder",
    "family": "weather_emos",
    "venue": "kalshi",
    "asset_class": "weather",
    "mode": "maker",
    "aum_tier": "tier0",
}

# At most 2 monotonic free parameters / <= 6 pre-registered arms.
PARAM_GRID: list[dict[str, Any]] = [
    {"min_edge_cents": 2.0, "quote_size": 10},
]


def generate_signals(
    stream: Sequence[dict[str, Any]],
    params: dict[str, Any],
) -> list[dict[str, Any]]:
    """Pure causal signal emitter using strictly ts_recv_ns <= decision_ts_ns.

    Each input event carries at minimum `ts_recv_ns`, `market_id`, `best_bid`, `best_ask`, and
    optional `fair_prob`. Never inspect future elements of `stream`.
    """
    min_edge = float(params["min_edge_cents"]) / 100.0
    size = int(params["quote_size"])
    signals: list[dict[str, Any]] = []
    for ev in stream:
        fair = ev.get("fair_prob")
        ask = ev.get("best_ask")
        if fair is None or ask is None:
            continue
        if float(fair) - float(ask) >= min_edge:
            signals.append({
                "decision_ts_ns": int(ev["ts_recv_ns"]),
                "market_id": ev["market_id"],
                "side": "buy_yes",
                "limit_price": float(ask),
                "size": size,
            })
    return signals
