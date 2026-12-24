"""Per-wallet demotion for the ranker bake-off.

A ``Demoter`` conforms to the Protocol (``ranker/__init__.py``):
``should_demote(wallet, live_pnl, *, as_of) -> bool``. It reads the accumulated forward copy
P&L (the ``pe-backtest`` injected-set ``pnl_by_period`` handoff) and decides whether a wallet is
a PROVEN money-loser. ``policy_knockout_backfill`` / ``policy_hybrid_displacement`` own which
wallets to evict; this owns the statistical evidence bar.

The research demoter requires enough closed periods, a negative upper confidence bound
on mean period P&L and negative cumulative realized P&L. The service separately uses
per-fill evidence and trailing-window P&L.
"""
import math

import numpy as np
import pandas as pd


class EmpiricalBernsteinDemoter:
    """Demote iff a wallet is a PROVEN loser: the empirical-Bernstein (Maurer-Pontil) UPPER
    confidence bound on its mean per-period copy P&L is < 0 AND its cumulative realized P&L is < 0,
    over at least ``min_periods`` periods. The bound uses the observed per-period range as the
    bounded-support proxy (P&L per period is bounded by the flat stake x positions).

    ``upper = mean + sqrt(2 V ln(2/delta) / n) + 3 R ln(2/delta) / n`` (V = sample variance,
    R = observed range, or 1.0 when the range is zero). Demotion requires ``upper < 0``.

    The Maurer-Pontil bound assumes a fixed sample size. Policies repeatedly evaluate
    ``demote_set`` as evidence accumulates, so nominal ``delta`` does not provide a
    time-uniform false-demotion guarantee. The minimum-period and negative cumulative
    P&L gates limit demotions but do not correct for repeated testing.
    """

    name = "empirical_bernstein"

    def __init__(self, delta: float = 0.05, min_periods: int = 5):
        self.delta = delta
        self.min_periods = min_periods

    def _demote_from_pnl(self, pnl: np.ndarray) -> bool:
        """The Empirical-Bernstein demotion decision for one wallet's closed realized-pnl series.
        Factored out so a whole live_pnl frame can be judged in a single groupby (``demote_set``)
        instead of an O(wallets x rows) per-wallet rescan."""
        n = len(pnl)
        if n < self.min_periods:
            return False
        mean = float(pnl.mean())
        if mean >= 0.0 or float(pnl.sum()) >= 0.0:
            return False
        var = float(pnl.var(ddof=1)) if n > 1 else 0.0
        rng = float(pnl.max() - pnl.min())
        rng = rng if rng > 0 else 1.0
        ln = math.log(2.0 / self.delta)
        deviation = math.sqrt(2.0 * var * ln / n) + 3.0 * rng * ln / n
        return bool(mean + deviation < 0.0)

    def should_demote(self, wallet: str, live_pnl: pd.DataFrame, *, as_of: int) -> bool:
        if len(live_pnl) == 0:
            return False
        rows = live_pnl[(live_pnl["wallet"] == wallet) & (live_pnl["period_end"] <= as_of)]
        return self._demote_from_pnl(rows["realized_pnl"].to_numpy(dtype=float))

    def demote_set(self, live_pnl: pd.DataFrame, *, as_of: int) -> set:
        """Every wallet the demoter would demote, computed in ONE ``groupby`` over the periods closed
        by ``as_of``. Grouping avoids an O(wallets × rows) rescan. ``groupby(sort=False)``
        preserves the closed rows and their order for each wallet, giving the same
        empirical-Bernstein decision as the single-wallet predicate."""
        if len(live_pnl) == 0:
            return set()
        closed = live_pnl[live_pnl["period_end"] <= as_of]
        return {wallet for wallet, g in closed.groupby("wallet", sort=False)
                if self._demote_from_pnl(g["realized_pnl"].to_numpy(dtype=float))}


DEMOTER_REGISTRY: "dict[str, type]" = {EmpiricalBernsteinDemoter.name: EmpiricalBernsteinDemoter}
