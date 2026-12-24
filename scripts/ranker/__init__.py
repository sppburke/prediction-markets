"""Typed plugin contracts for the modular wallet-ranking evaluation harness.

The protocols define interchangeable ranking and evaluation components. The bake-off
grid varies estimator, deflator, policy, criteria and churn cost. Selector choice is
coupled to the policy.

``scripts/`` is a flat (non-package) module collection, so importing this sub-package
bootstraps its parent dir onto ``sys.path`` — submodules can then reuse the production
helpers ``ranker_duck`` / ``ranker_decay`` / ``rank_72hr_buyandhold`` directly (no drift).
"""
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable

import numpy as np
import pandas as pd

# scripts/ onto sys.path so submodules can `import ranker_duck` / `from ranker_decay import ...`.
_SCRIPTS_DIR = str(Path(__file__).resolve().parent.parent)
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

# --- Frame aliases. The position schema is defined in suff_stats.py. ---
SuffStats = pd.DataFrame      # one row per qualifying first-buy position
WalletScores = pd.DataFrame   # indexed by wallet; cols: score:float (higher=better), rank:int (1=best)
FollowSet = pd.DataFrame      # {wallet, weight}: hard top-k -> 1.0, soft/online -> continuous


@runtime_checkable
class Estimator(Protocol):
    """Per-wallet skill score. ``oos_validation`` enforces ``resolved_at <= as_of``
    to prevent look-ahead. ``weights[i]`` is the weight for the
    ``ss`` row with index label ``i`` (so ``weights[g.index]`` is valid). Compute
    ``uniqueness_weights`` on the EXACT frame passed to ``score`` — e.g. a ``split_walkforward``
    reset-index slice (per-step weights) — or pass full-frame weights with a label-preserving slice
    of that full frame. Do not mix the two."""

    name: str

    def score(self, ss: SuffStats, *, as_of: int, weights: np.ndarray) -> WalletScores: ...


@runtime_checkable
class SignalCombiner(Protocol):
    """Combine several estimator signals into one score."""

    name: str

    def combine(self, signals: dict[str, WalletScores], *, as_of: int) -> WalletScores: ...


@runtime_checkable
class Deflator(Protocol):
    """Multiple-testing deflation. Per-wallet (``n_trials`` = candidate count) AND grid-level
    (``n_trials`` = the full pre-registered multiplicity, including unscored confirmatory alternatives)."""

    name: str

    def deflate(self, scores: WalletScores, *, n_trials: int, as_of: int) -> WalletScores: ...


@runtime_checkable
class Selector(Protocol):
    """Pick/weight the followed set. Stateful: ``state`` carries across walk-forward steps
    (TTTS / BOA / sleeping-experts); full-rerank ignores it."""

    name: str

    def select(self, scores: WalletScores, *, k: int,
               state: object | None) -> tuple[FollowSet, object]: ...


@runtime_checkable
class SetTransitionPolicy(Protocol):
    """Determine how the followed set evolves between periods. The driver computes churn.
    ``live_pnl`` contains realized rows from the pe-backtest P&L handoff."""

    name: str

    def step(self, prev: FollowSet, fresh: WalletScores, live_pnl: pd.DataFrame, *,
             as_of: int) -> FollowSet: ...


@runtime_checkable
class IntegrityFilter(Protocol):
    """Wash / arb / single-whale integrity mask. Returns a bool array (True = keep)."""

    name: str

    def mask(self, ss: SuffStats, scores: WalletScores, *, as_of: int) -> np.ndarray: ...


@runtime_checkable
class CapacityFilter(Protocol):
    """Liquidity/impact haircut: down-weight wallets whose edge lives in markets too thin
    for a ``dollar`` copy."""

    name: str

    def haircut(self, ss: SuffStats, scores: WalletScores, *, dollar: float) -> WalletScores: ...


@runtime_checkable
class Demoter(Protocol):
    """Demotion decision from accumulated live copy P&L. ``should_demote`` is the single-wallet
    predicate; ``demote_set`` is the batched form the selection policies use — every demotion in one
    pass, NOT a per-wallet rescan of ``live_pnl`` (an implementation must provide both)."""

    name: str

    def should_demote(self, wallet: str, live_pnl: pd.DataFrame, *, as_of: int) -> bool: ...

    def demote_set(self, live_pnl: pd.DataFrame, *, as_of: int) -> set: ...


@runtime_checkable
class Validator(Protocol):
    """Walk-forward / winner's-curse inference over the leaderboard (not per-wallet).
    ``n_configs`` = the pre-registered ``N_GRID``."""

    name: str

    def assess(self, leaderboard: pd.DataFrame, *, n_configs: int) -> pd.DataFrame: ...


@dataclass(frozen=True)
class Criteria:
    """One point on the criteria grid."""

    active_within_secs: int   # maximum age of the last in-sample entry in seconds, zero disables the gate
    ttr_hours: float          # TTR horizon: 24/48/72
    price_min: float
    price_max: float
    half_life_days: float     # decay; <= 0 = flat/legacy
    min_trl: int              # MinTRL gate


__all__ = [
    "SuffStats", "WalletScores", "FollowSet",
    "Estimator", "SignalCombiner", "Deflator", "Selector", "SetTransitionPolicy",
    "IntegrityFilter", "CapacityFilter", "Demoter", "Validator", "Criteria",
]
