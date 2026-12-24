"""Selectors choose and weight the followed set for the ranker bake-off.

Each selector conforms to the ``Selector`` Protocol (``ranker/__init__.py``):
``select(scores, *, k, state) -> (FollowSet, state)``. ``FollowSet`` is a ``{wallet, weight}``
frame (hard top-k -> weight 1.0; soft/online -> continuous). ``state`` is opaque and carries
across walk-forward steps for the stateful/online members; the hard selectors ignore it.

``top_k`` is the hard-set baseline. ``online_exp_weights`` supplies continuous weights
for ``policy_online_weighting``. Both implement the same protocol.
"""
import numpy as np
import pandas as pd

from . import FollowSet, WalletScores


def _follow_set(wallets: list, weights: np.ndarray) -> FollowSet:
    return pd.DataFrame({"wallet": list(wallets), "weight": np.asarray(weights, dtype=float)})


class TopK:
    """Take the ``k`` best-ranked wallets at weight 1.0. The selector is stateless
    and returns ``state`` unchanged."""

    name = "top_k"

    def select(self, scores: WalletScores, *, k: int,
               state: "object | None") -> "tuple[FollowSet, object]":
        top = scores.nsmallest(min(k, len(scores)), "rank")
        return _follow_set(top.index.to_list(), np.ones(len(top))), state


class OnlineExpWeights:
    """Online soft selector. Carry an
    EWMA of each wallet's score across walk-forward steps, then weight the top-k by an
    exponential (softmax) of the smoothed score, scaled to sum to the set size so the soft set's
    total mass matches a hard top-k of ``k`` wallets at weight 1.0.

    ``state`` is the ``dict[wallet -> smoothed_score]`` carried between steps (a fresh wallet
    seeds at its current score). This is the selector that ``policy_online_weighting`` IS.

    The EWMA and softmax calculation is deterministic and uses no RNG.
    """

    name = "online_exp_weights"

    def __init__(self, eta: float = 4.0, alpha: float = 0.5):
        self.eta = eta          # inverse softmax temperature, higher values concentrate weight
        self.alpha = alpha      # EWMA weight on the current step's score

    def select(self, scores: WalletScores, *, k: int,
               state: "object | None") -> "tuple[FollowSet, object]":
        prev: dict = dict(state) if state else {}
        smoothed = {
            wallet: self.alpha * float(sc) + (1.0 - self.alpha) * prev.get(wallet, float(sc))
            for wallet, sc in scores["score"].items()
        }
        if not smoothed or k <= 0:                    # an empty top set has no maximum for softmax
            return _follow_set([], np.empty(0)), smoothed
        s = pd.Series(smoothed)
        top = s.nlargest(min(k, len(s)))
        z = np.exp(self.eta * (top.to_numpy() - top.to_numpy().max()))
        weights = z / z.sum() * len(top)        # sum to len(top) (~k), matching hard-set mass
        return _follow_set(top.index.to_list(), weights), smoothed


SELECTOR_REGISTRY: "dict[str, type]" = {
    cls.name: cls for cls in (TopK, OnlineExpWeights)
}
