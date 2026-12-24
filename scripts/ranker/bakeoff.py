"""Drive the staged bake-off over the pre-registered grid.

Composes the harness modules (estimators / deflation / selectors / demotion / policies /
oos_validation) into the three-stage sweep that emits the §Deliverable:

  * Rank estimators with a cheap forward-copy proxy. This screen is advisory because
    its objective differs from realized plus mark-to-market P&L.
  * Freeze the grid and full trial count before scoring so deflation covers the search.
  * Run each scored configuration as a walk-forward trajectory (the policy axis calls ``pe-backtest``
       per step via an injected ``BacktestRunner``) -> a grid-deflated leaderboard -> a recommended
       winner (with AKM/MRSW/FCR winner's-curse uncertainty) or an explicit NO-GO, cross-checked
       against the live cohort's ``paper_fills`` realized P&L.

The bake-off RUN is an OPERATOR step (it shells out to the Rust ``pe-backtest`` over the 136GB
cache); ``main`` is that entry point. CI exercises the stage functions on synthetic inputs with a
fake ``BacktestRunner`` (no cache, no network) — every stage is a plain function over frames.

The default criteria disable recency and track-record gates with ``active_within_secs=0``
and ``min_trl=0`` so the default level does not silently drop candidates.
"""
# Operator ergonomics: allow ``python scripts/ranker/bakeoff.py …`` in addition to the
# ``python -m ranker.bakeoff …`` form. Run as a bare script, this file's own directory
# (``scripts/ranker/``) is ``sys.path[0]``, so the stdlib ``import selectors`` performed
# by ``subprocess`` (below) resolves to the harness ``scripts/ranker/selectors.py`` and
# crashes at import (a package-relative import with no parent). Re-exec as the proper
# package module — ``scripts/`` on ``sys.path``, ``scripts/ranker/`` off it — so both the
# relative harness imports and the stdlib imports resolve correctly. Skipped under
# ``-m``/``import`` (then ``__package__`` is ``"ranker"``, so this is a no-op).
if __name__ == "__main__" and not __package__:
    import os as _os
    import runpy as _runpy
    import sys as _sys

    _here = _os.path.dirname(_os.path.abspath(__file__))
    _scripts = _os.path.dirname(_here)
    _sys.path[:] = [p for p in _sys.path if _os.path.abspath(p or ".") != _here]
    if _scripts not in _sys.path:
        _sys.path.insert(0, _scripts)
    _runpy.run_module("ranker.bakeoff", run_name="__main__", alter_sys=True)
    raise SystemExit(0)

import argparse
import concurrent.futures
import itertools
import json
import multiprocessing
import os
import shutil
import subprocess
import time
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path

# Pin BLAS to a single thread BEFORE numpy/scipy import. The process executor (run_trajectories,
# executor="process") shares the materialized `ss` frame with fork workers copy-on-write; a parent
# that has already spawned a BLAS thread pool can deadlock a forked child's first BLAS call. The
# bake-off parallelises across PROCESSES, not BLAS threads, so pinning to 1 here makes fork safe and
# is negligible for this workload (DuckDB has its own threads; the hot `uniqueness_weights` is pure
# Python). `setdefault` so an explicit operator override still wins.
for _blas_var in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ.setdefault(_blas_var, "1")

import numpy as np
import pandas as pd
from scipy.stats import kurtosis, skew

from ranker_decay import _SD_FLOOR, weighted_stats  # keep gate statistics aligned with the ranker

from . import Criteria, FollowSet, SuffStats, WalletScores
from .demotion import EmpiricalBernsteinDemoter
from .deflation import DeflatedSharpe
from .estimators import REGISTRY as ESTIMATOR_REGISTRY, clv_diagnostic
from .oos_validation import (
    HansenSPA,
    PBO,
    RomanoWolf,
    akm_inference_on_winners,
    brown_goetzmann_cpr,
    fcr_selected_ci,
    mrsw_rank_cs,
    paper_fills_crosscheck,
    split_walkforward,
    uniqueness_weights,
)
from .policies import FullRerank, HybridDisplacement, KnockoutBackfill, OnlineWeighting
from .selectors import OnlineExpWeights

# `is_horizon_mtm` flags the single per-wallet forward-MTM row
# (`unrealized_pnl` = the window flow; realized day rows carry `is_horizon_mtm=False`,
# `unrealized_pnl=0`). `open_at_horizon`/`marked_at_horizon` are MTM coverage counts on
# the MTM row (0 on day rows). The objective sums realized+unrealized over the window;
# the realized-only demoter/live_pnl path filters `~is_horizon_mtm`.
# `positions_in_window` (open-at-horizon + closed-in-window) is the
# open-fraction denominator, and `resolution_lags_secs` (per open-at-horizon position,
# `resolved_at − as_of`; `-1` = censored) is the resolution-lag distribution — ADVISORY
# diagnostics carried on the MTM row only, never inputs to the objective or the verdict.
_PNL_COLUMNS = ["wallet", "period_end", "realized_pnl", "unrealized_pnl", "n_fills", "notional",
                "is_horizon_mtm", "open_at_horizon", "marked_at_horizon",
                "positions_in_window", "resolution_lags_secs"]
# Challengers must beat the t_stat_baseline estimator under the baseline policy.
BASELINE_ESTIMATOR = "t_stat_baseline"
BASELINE_POLICY = "policy_full_rerank"
NO_DEFLATION = "none"

# Selection thresholds mirror the canonical names and values in docs/_GLOSSARY.md.
RANKER_FDR_Q = 0.05          # ranker_fdr_q     — family significance / alpha for the winner gate
RANKER_PBO_MAX = 0.5         # ranker_pbo_max   — leaderboard PBO (overfit) ceiling [HARD GATE]
RANKER_DSR_MIN = 0.5         # ranker_dsr_min   — per-step per-wallet Deflated-Sharpe gate [HARD]
# ranker_grid_dsr_min is ADVISORY (reported, not gated): the RW/SPA/PBO panel already deflates the
# leaderboard, so gating the per-config grid-DSR on top double-counts the correction and rejects
# genuinely-good configs (a +0.8/period config deflates to DSR≈0.93 at N=20 — below 0.95). The
# winner's grid-DSR is flagged when below this bar for operator review.
RANKER_GRID_DSR_MIN = 0.95   # ranker_grid_dsr_min — leaderboard grid-DSR advisory floor [REPORT]
# Minimum walk-forward periods (as_of cutoffs) before the CSCV / Romano-Wolf / Hansen-SPA
# / DSR panel is trustworthy; below it those bootstrap gates degenerate to a SILENT always-NO-GO, so
# the winner gate emits an EXPLICIT "insufficient periods" verdict and `--steps` defaults to it.
RANKER_MIN_PERIODS = 24      # ranker_min_periods — min as_of points for a trustworthy verdict [GATE]
# The per-admission copy cost approximates the cost of opening a position.
# The copy-trader is a TAKER on entry and holds to resolution (no exit), so per new $25 position the
# cost ≈ the Polymarket taker fee `25·feeRate·(1−p̄)` ≈ $0.625 at a blended ~0.05 rate and band-center
# p̄≈0.5, plus ~$0.12 slippage ≈ $0.75 (docs/reference; swept {0, this} for sensitivity, glossary-
# tunable). The compute ceiling bounds the search surface. `n_grid_full × steps`
# (the naive injected-set backtest count; the in-run memo collapses it far below this) may not exceed
# it — the default sweep is 5·2·4·12·2 = 960 configs × 24 steps = 23 040, under the 30 000 ceiling.
RANKER_CHURN_COST_USD = 0.75       # ranker_churn_cost_usd — per-admission copy entry cost (USD)
RANKER_BAKEOFF_MAX_BACKTESTS = 30_000  # ranker_bakeoff_max_backtests — n_grid_full × steps cap

# Research sweep levels live here and in docs/31. The glossary defines `ranker_min_trl`.
# Put operator defaults first in every tuple so `build_criteria_grid()[0]` supplies the
# canonical screen and baseline criteria. itertools.product varies the last axis fastest.
TTR_HOURS_LEVELS = (72.0, 24.0, 48.0)          # TTR horizon sweep (hours); 72h = operator default
PRICE_BANDS = ((0.15, 0.85), (0.30, 0.70))     # entry-band sweep; the wide 0.15–0.85 band first
MIN_TRL_LEVELS = (0, 20)                        # ranker_min_trl sweep; 0 = no gate (default), 20 = small
OPERATOR_DEFAULT_CRITERIA = Criteria(
    active_within_secs=0, ttr_hours=72.0, price_min=0.15, price_max=0.85,
    half_life_days=0.0, min_trl=0)              # == build_criteria_grid()[0]; the canonical level


# ───────────────────────── Grid pre-registration ─────────────────────────
@dataclass(frozen=True)
class GridPoint:
    """One pre-registered config. The selector axis is coupled into the policy in v1 (hard
    policies select top-k by rank; ``policy_online_weighting`` uses the online selector), so the
    grid axes are estimator x deflator x policy x criteria x churn_cost."""

    estimator: str
    deflator: str
    policy: str
    criteria: Criteria
    churn_cost: float

    @property
    def key(self) -> str:
        c = self.criteria
        return (f"{self.estimator}|{self.deflator}|{self.policy}"
                f"|ttr{c.ttr_hours}_pb{c.price_min}-{c.price_max}_act{c.active_within_secs}"
                f"_trl{c.min_trl}_hl{c.half_life_days}|churn{self.churn_cost}")


@dataclass(frozen=True)
class BakeoffAxes:
    """The discrete levels of every grid axis — enumerated ONCE up front so ``N_GRID`` is fixed
    before any config is scored."""

    estimators: tuple
    deflators: tuple
    policies: tuple
    criteria: tuple
    churn_costs: tuple

    def enumerate_grid(self) -> list:
        return [GridPoint(e, d, p, c, ch) for e, d, p, c, ch in itertools.product(
            self.estimators, self.deflators, self.policies, self.criteria, self.churn_costs)]


def pre_register_grid(axes: BakeoffAxes, *, created_at: int = 0,
                      grid_override: "list | None" = None) -> dict:
    """Freeze the scored grid before evaluation. No configurations may be added afterwards.

    With ``grid_override``, ``n_grid`` and ``grid_keys`` describe the scored subset used by
    bootstrap validators. DSR uses the full multiplicity computed independently in
    ``run_bakeoff``. Only override manifests record ``n_grid_full`` and ``confirmatory``."""
    grid = axes.enumerate_grid() if grid_override is None else list(grid_override)
    keys = [g.key for g in grid]
    if len(set(keys)) != len(keys):
        # A key collision silently merges two distinct configs into one matrix column,
        # corrupting N_GRID and every grid-level Validator. Fail loudly at pre-registration.
        from collections import Counter
        dupes = sorted(k for k, c in Counter(keys).items() if c > 1)
        raise ValueError(f"grid key collision: {len(dupes)} duplicate config key(s), e.g. "
                         f"{dupes[:3]} — distinct GridPoints must produce distinct keys")
    manifest = {
        "created_at": created_at,
        "n_grid": len(grid),
        "axes": {
            "estimators": list(axes.estimators), "deflators": list(axes.deflators),
            "policies": list(axes.policies), "churn_costs": list(axes.churn_costs),
            "n_criteria": len(axes.criteria),
        },
        "grid_keys": [g.key for g in grid],
    }
    if grid_override is not None:
        # Provenance only: the DSR bar reads the run_bakeoff `n_grid_full` local, not this field.
        manifest["n_grid_full"] = len(axes.enumerate_grid())
        manifest["confirmatory"] = True
    return manifest


# ───────────────────────── criteria + eligibility ─────────────────────────
def slice_by_criteria(ss: SuffStats, criteria: Criteria) -> SuffStats:
    """Apply the STATIC criteria filters (TTR horizon, price band) to the materialized superset.
    The per-``as_of`` recency / MinTRL gates are applied per step (they depend on the cutoff)."""
    ttr_secs = criteria.ttr_hours * 3600.0
    horizon = (ss["ttr_ref"] - ss["entry_ts"]) <= ttr_secs
    band = (ss["price"] >= criteria.price_min) & (ss["price"] <= criteria.price_max)
    return ss[horizon & band]


def eligible_wallets(in_sample: SuffStats, criteria: Criteria, *, as_of: int) -> set:
    """Wallets passing the per-``as_of`` recency and MinTRL gates must have their
    last in-sample entry within ``active_within_secs`` of ``as_of`` (0 = no gate) and
    at least ``min_trl`` in-sample positions (0 = no gate)."""
    if in_sample.empty:
        return set()
    grp = in_sample.groupby("wallet", sort=False)
    last = grp["entry_ts"].max()
    count = grp.size()
    ok = count >= max(criteria.min_trl, 0)
    if criteria.active_within_secs > 0:
        ok &= last >= as_of - criteria.active_within_secs
    return set(last.index[ok.to_numpy()])


def build_criteria_grid(*, ttr_hours_levels=TTR_HOURS_LEVELS, price_bands=PRICE_BANDS,
                        min_trl_levels=MIN_TRL_LEVELS, active_within_secs: int = 0,
                        half_life_days: float = 0.0) -> tuple:
    """The criteria grid is the Cartesian product of the TTR, entry-band and MinTRL
    levels. The level tuples are ordered operator-default-FIRST (72h TTR, the wide 0.15–0.85 band,
    no-MinTRL-gate) and ``itertools.product`` varies the last axis fastest, so ``[0]`` — the
    canonical level for both the estimator screen and the baseline configuration —
    is the operator default by construction. ``active_within_secs`` and ``half_life_days`` are held
    constant across the grid: ``half_life_days`` is carried-but-INERT in v1 (consumed by no
    estimator/filter — it only labels the config key), so sweeping it would merely duplicate grid
    columns. Repeated levels produce colliding configuration keys, which
    ``pre_register_grid`` rejects."""
    return tuple(
        Criteria(active_within_secs, ttr, pmin, pmax, half_life_days, trl)
        for ttr, (pmin, pmax), trl in itertools.product(
            ttr_hours_levels, price_bands, min_trl_levels))


def build_default_axes(args_like=None, *, estimators) -> "BakeoffAxes":
    """The full ``BakeoffAxes`` determine DSR multiplicity.
    ``estimators`` is the post-``true_clv_preflight`` tuple (computed in
    ``main`` from ``ss`` + ``clv_views``); it is passed in, NOT re-derived here — this function never
    re-runs the preflight. ``args_like`` (an argparse ``Namespace``) supplies the operator's swept
    levels for a normal run; ``None`` -> the committed full-sweep defaults (3·TTR × 2·band × 2·MinTRL
    criteria, all four policies, ``{0, ranker_churn_cost_usd}`` churn), which is what the confirmatory
    path uses so its honest ``n_grid_full`` is the full pre-screen multiplicity regardless of any CLI
    narrowing. Builds the deflator axis ``(none, deflated_sharpe)`` and ``build_criteria_grid`` with
    KEYWORD args (the builder is keyword-only)."""
    if args_like is None:
        policies = (FullRerank.name, KnockoutBackfill.name,
                    HybridDisplacement.name, OnlineWeighting.name)
        ttr, bands, min_trl = TTR_HOURS_LEVELS, PRICE_BANDS, MIN_TRL_LEVELS
        churn = RANKER_CHURN_COST_USD
    else:
        policies = tuple(args_like.policies)
        ttr, bands, min_trl = tuple(args_like.ttr_hours), tuple(args_like.bands), tuple(args_like.min_trl)
        churn = args_like.churn_cost
    return BakeoffAxes(
        estimators=tuple(estimators),
        deflators=(NO_DEFLATION, DeflatedSharpe.name),
        policies=policies,
        criteria=build_criteria_grid(ttr_hours_levels=ttr, price_bands=bands, min_trl_levels=min_trl),
        churn_costs=(0.0, churn))


# ───────────────────────── deflation gate (per-wallet) ─────────────────────────
def _wallet_sharpe_moments(in_sample: SuffStats, wallets, weights=None) -> pd.DataFrame:
    """Per-wallet net-edge Sharpe moments ``[sr, n_obs, skew, kurt]`` (non-excess kurtosis) for the
    Deflated-Sharpe gate. The SR mean and standard deviation use the uniqueness-weighted
    ``ranker_decay.weighted_stats`` the estimators use (so the gate and the ranker agree on a
    wallet's edge); ``n_obs`` is the Kish effective sample size; skew/kurt are the (unweighted)
    shape corrections for the DSR. ``weights`` is positional, aligned to ``in_sample``'s
    RangeIndex; ``None`` -> uniform (bitwise-identical to the legacy unweighted gate). Wallets with
    < 2 effective positions or zero dispersion are omitted (zero-dispersion positives are handled by
    the caller)."""
    # O(n), not O(wallets x rows): group the frame ONCE instead of re-filtering `in_sample` by a string
    # == for every candidate (~billions of comparisons per cell at full-universe scale). groupby
    # (sort=False) keeps each wallet's rows in original order WITH their original RangeIndex, so `net`,
    # `g.index` and the positional `weights[g.index]` — hence every moment — are BIT-IDENTICAL to the
    # per-wallet filter; iterating `wallets` preserves the output row order.
    groups = dict(tuple(in_sample[in_sample["wallet"].isin(set(wallets))].groupby("wallet", sort=False)))
    rows = []
    for wallet in wallets:
        g = groups.get(wallet)
        if g is None:
            continue
        net = ((g["payoff"] - g["_eff"]) / g["_eff"]).to_numpy()
        if net.size < 2:
            continue
        w = np.ones(net.size) if weights is None else weights[g.index.to_numpy()]
        mean, sd, n_eff, _ = weighted_stats(net, w)
        if not (n_eff >= 2 and sd > _SD_FLOOR):    # float-noise dispersion (~1e-16) is not signal
            continue
        rows.append((wallet, mean / sd, n_eff,
                     float(skew(net)), float(kurtosis(net, fisher=False))))
    return pd.DataFrame(rows, columns=["wallet", "sr", "n_obs", "skew", "kurt"]).set_index("wallet")


def _zero_dispersion_positive(in_sample: SuffStats, wallets) -> set:
    """Find already-scored wallets with at least two positions, positive mean net edge
    and dispersion numerically indistinguishable from zero. Their Sharpe is undefined,
    so the DSR threshold does not veto the estimator's choice."""
    # O(n) groupby, not the O(wallets x rows) per-wallet re-filter (returns a set, so order is
    # irrelevant). Each wallet's `net` is identical to the filter version -> same keep set, bit-identical.
    keep = set()
    for wallet, g in in_sample[in_sample["wallet"].isin(set(wallets))].groupby("wallet", sort=False):
        net = ((g["payoff"] - g["_eff"]) / g["_eff"]).to_numpy()
        # isclose, not == 0: a mathematically-constant series can carry ~1e-16 std from float
        # accumulation (np.std of 6 identical values != 0.0 exactly), so an exact test is fragile.
        if net.size >= 2 and bool(np.isclose(net.std(ddof=1), 0.0, atol=1e-12)) \
                and float(net.mean()) > 0.0:
            keep.add(wallet)
    return keep


def apply_deflation_gate(scores: WalletScores, in_sample: SuffStats, deflator: str, *,
                         n_trials: int, weights=None,
                         threshold: float = RANKER_DSR_MIN) -> WalletScores:
    """Per-wallet deflation gate. ``none`` -> passthrough. ``deflated_sharpe`` -> keep only wallets
    whose Deflated Sharpe (``P(true SR > expected-max-null SR)`` at ``n_trials`` candidates) is at
    least ``threshold`` (``ranker_dsr_min``) — the winner's-curse correction applied at selection
    time. ``weights`` aligns the gate's Sharpe with the ranker's uniqueness-weighted edge.
    Positive wallets with effectively zero dispersion bypass the bar."""
    if deflator == NO_DEFLATION or scores.empty:
        return scores
    if deflator != DeflatedSharpe.name:
        raise ValueError(f"unknown deflator {deflator!r}")
    keep = _zero_dispersion_positive(in_sample, scores.index)
    moments = _wallet_sharpe_moments(in_sample, scores.index, weights)
    if not moments.empty:
        deflated = DeflatedSharpe().deflate(moments, n_trials=n_trials, as_of=0)
        keep |= set(deflated.index[deflated["dsr"].fillna(0.0) >= threshold])
    return scores.loc[scores.index.intersection(list(keep))]


# ───────────────────────── Backtest runner ─────────────────────────
class SubprocessBacktestRunner:
    """Run the Rust ``pe-backtest`` injected-set path and
    parses ``pnl_by_period.ndjson``. Writes a newline-delimited lowercase-hex wallet file, sets the
    figment env (``PE_BACKTEST_INJECTED_WALLETS_PATH`` / ``PE_BACKTEST_FLAT_USD`` (required) /
    ``PE_BACKTEST_MAX_TRADE_COUNT=0`` (bounded-load guard off) / ``PE_BACKTEST_OUTPUT_DIR`` /
    ``PE_BOOTSTRAP_CACHE_PATH``), runs the binary, and reads the per-(wallet, day) P&L it emits.

    Each call runs a full injected-set backtest. The compute ceiling limits this cost
    before grid evaluation. CI injects a fake runner.
    """

    def __init__(self, binary: str, cache_path: str, output_dir: str,
                 extra_env: "dict | None" = None):
        self.binary = binary
        self.cache_path = cache_path
        self.output_dir = Path(output_dir)
        self.extra_env = extra_env or {}

    def run(self, wallets: list, *, flat_usd: float,
            window: "tuple | None" = None,
            max_hours_to_expiry: "float | None" = None,
            min_signal_price: "float | None" = None,
            max_signal_price: "float | None" = None) -> pd.DataFrame:
        # Per-CALL scratch dir: `pe-backtest` writes a FIXED filename (`pnl_by_period.ndjson`) into
        # `PE_BACKTEST_OUTPUT_DIR`, so the parallel `run_trajectories` seam (concurrent backtests)
        # requires a distinct directory per call to avoid clobbering wallet files and output.
        # A fresh directory also prevents a missing output file from reusing a prior run's P&L.
        # A binary that emits nothing yields an empty frame. The result frame
        # is independent of the (random) dir name, so determinism is preserved; cleaned up after parse.
        self.output_dir.mkdir(parents=True, exist_ok=True)
        call_dir = Path(tempfile.mkdtemp(dir=self.output_dir))
        try:
            wallet_file = call_dir / "injected_wallets.txt"
            # The cache stores lowercase wallet_hex and pe-backtest matches injected
            # wallets against it, so a stray upper/mixed-case id would silently match NOTHING.
            # Lowercase defensively (the docstring's "lowercase-hex" contract) so a casing slip
            # upstream cannot zero out the fills.
            wallet_file.write_text("\n".join(w.lower() for w in wallets) + "\n")
            out_file = call_dir / "pnl_by_period.ndjson"
            env = {
                **os.environ,
                "PE_BACKTEST_INJECTED_WALLETS_PATH": str(wallet_file),
                "PE_BACKTEST_FLAT_USD": str(flat_usd),
                "PE_BACKTEST_MAX_TRADE_COUNT": "0",
                "PE_BACKTEST_OUTPUT_DIR": str(call_dir),
                "PE_BOOTSTRAP_CACHE_PATH": self.cache_path,
                **self.extra_env,
            }
            # Pass the forward-MTM window (as_of, horizon) so the
            # binary marks still-open positions at the horizon (PE_BACKTEST_MTM_WINDOW_*).
            # Without it the binary keeps the unrealized_pnl=0.0 sentinel.
            if window is not None:
                as_of, horizon_end = window
                env["PE_BACKTEST_MTM_WINDOW_START_UNIX"] = str(int(as_of))
                env["PE_BACKTEST_MTM_WINDOW_END_UNIX"] = str(int(horizon_end))
            # Forward filtering passes the selection price band and TTR horizon to pe-backtest.
            # Unset values retain the broad-copy defaults. The integer-hour argument is exact
            # for the default TTR levels but truncates fractional CLI levels.
            if max_hours_to_expiry is not None:
                env["PE_BACKTEST_MAX_HOURS_TO_EXPIRY"] = str(int(max_hours_to_expiry))
            if min_signal_price is not None:
                env["PE_BACKTEST_MIN_SIGNAL_PRICE"] = str(min_signal_price)
            if max_signal_price is not None:
                env["PE_BACKTEST_MAX_SIGNAL_PRICE"] = str(max_signal_price)
            subprocess.run([self.binary], env=env, check=True)
            return parse_pnl_by_period(out_file)
        finally:
            shutil.rmtree(call_dir, ignore_errors=True)


def parse_pnl_by_period(path) -> pd.DataFrame:
    """Parse ``pnl_by_period.ndjson`` into a frame with the pinned columns. An empty
    or absent file yields an empty frame (an injected set may have no fills)."""
    path = Path(path)
    if not path.exists():
        return pd.DataFrame(columns=_PNL_COLUMNS)
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    if not rows:
        return pd.DataFrame(columns=_PNL_COLUMNS)
    df = pd.DataFrame(rows)
    # Older `pe-backtest` output can omit resolution diagnostics. Backfill
    # safe defaults so the parse never KeyErrors — `positions_in_window` falls back to the open count
    # and `resolution_lags_secs` to empty (no lags surfaced) rather than fabricating data.
    if "positions_in_window" not in df.columns:
        df["positions_in_window"] = df.get("open_at_horizon", 0)
    if "resolution_lags_secs" not in df.columns:
        df["resolution_lags_secs"] = [[] for _ in range(len(df))]
    return df[_PNL_COLUMNS]


def _lag_distribution(resolved_secs: list, censored: int) -> dict:
    """Summarize resolution lags for positions open at the horizon, including the
    spread of ``resolved_at − as_of`` (in DAYS) for positions still open at the horizon that
    eventually settled, plus the ``censored`` count of positions whose market never resolved in the
    cache. Quantifies *how slow* the unresolved forward edge is — the resolution-speed residual that
    coverage (``marked / open``) alone does not measure. ADVISORY: never feeds the verdict."""
    n = len(resolved_secs)
    total = n + max(int(censored), 0)
    if n == 0:
        return {"n": 0, "censored": int(max(censored, 0)),
                "censored_frac": (1.0 if total > 0 else None),
                "p50_days": None, "p90_days": None, "max_days": None}
    a = np.sort(np.asarray(resolved_secs, dtype=float)) / 86_400.0     # seconds → days
    return {"n": n, "censored": int(max(censored, 0)),
            "censored_frac": (float(censored / total) if total > 0 else None),
            "p50_days": float(np.percentile(a, 50)),
            "p90_days": float(np.percentile(a, 90)),
            "max_days": float(a[-1])}


class _SingleFlightCache:
    """Thread-safe memo with single-flight: concurrent ``get_or_compute(key, factory)`` for the SAME
    key invokes ``factory`` exactly once; the other callers block on the in-flight result. The cached
    value is independent of WHICH thread computed it or in what order — ``factory`` must be a pure
    function of ``key`` — so it preserves bit-identical results when ``run_trajectories`` runs
    trajectories concurrently (the parallel seam needs a thread-safe backtest memo AND uniqueness
    cache, both of which are pure-of-key). With one thread it degenerates to a plain memo. ``calls``
    counts successful ``factory`` invocations. Failed calls are excluded. A waiter checks for
    a cached result before propagating the owner's failure. ``lookups`` counts requests (so speedup is
    ``lookups / calls``). ``factory`` runs OUTSIDE the lock, so a slow compute (a ``pe-backtest``
    subprocess) never blocks a hit on a different key."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cache: dict = {}
        self._inflight: dict = {}                 # key -> {"event", "exc"} record while one thread computes
        self.calls = 0
        self.lookups = 0

    def get_or_compute(self, key, factory):
        with self._lock:
            self.lookups += 1
            if key in self._cache:
                return self._cache[key]
            rec = self._inflight.get(key)
            owner = rec is None
            if owner:
                rec = {"event": threading.Event(), "exc": None}
                self._inflight[key] = rec
        if not owner:                             # another thread owns this key — wait for its result
            rec["event"].wait()
            with self._lock:
                if key in self._cache:
                    return self._cache[key]
            # If no retry result is already cached, propagate the original owner's exception
            # from the waiter's held record so a later recomputing owner cannot mask it.
            if rec["exc"] is not None:
                raise rec["exc"]
            raise RuntimeError(f"single-flight: owner failed to compute {key!r}")
        try:
            value = factory()
        except BaseException as exc:
            rec["exc"] = exc
            with self._lock:
                self._inflight.pop(key, None)
            rec["event"].set()
            raise
        with self._lock:
            self._cache[key] = value
            self._inflight.pop(key, None)
            self.calls += 1
        rec["event"].set()
        return value


class MemoizingBacktestRunner:
    """Memoize injected-set backtests within one run using sorted wallets, flat stake,
    MTM window, maximum TTR and both signal-price bounds. The window determines horizon
    marks and the criteria determine copied trades. Churn is deducted afterwards, so
    configurations differing only in churn can reuse the same result.

    The cache has no cross-run persistence or eviction. Downstream operations leave the
    cached frame unchanged. Threads share a single-flight cache, while process workers
    have private memos. ``lookups / calls`` measures requests per successful computation.
    """

    def __init__(self, inner):
        self.inner = inner
        self._cache = _SingleFlightCache()

    def run(self, wallets: list, *, flat_usd: float,
            window: "tuple | None" = None,
            max_hours_to_expiry: "float | None" = None,
            min_signal_price: "float | None" = None,
            max_signal_price: "float | None" = None) -> pd.DataFrame:
        # TTR and price bounds change forward P&L even for identical followed sets.
        # Include them in the key, using None for each unset legacy bound.
        key = (tuple(sorted(wallets)), flat_usd, window,
               max_hours_to_expiry, min_signal_price, max_signal_price)
        return self._cache.get_or_compute(
            key, lambda: self.inner.run(
                list(wallets), flat_usd=flat_usd, window=window,
                max_hours_to_expiry=max_hours_to_expiry, min_signal_price=min_signal_price,
                max_signal_price=max_signal_price))

    @property
    def calls(self) -> int:
        return self._cache.calls

    @property
    def lookups(self) -> int:
        return self._cache.lookups


# ───────────────────────── policy construction ─────────────────────────
def build_policy(name: str, *, k: int, demoter, displacement_margin: int):
    """Construct an isolated policy for a trajectory start or a no-signal reset."""
    if name == FullRerank.name:
        return FullRerank(k)
    if name == KnockoutBackfill.name:
        return KnockoutBackfill(k, demoter)
    if name == HybridDisplacement.name:
        return HybridDisplacement(k, demoter, displacement_margin)
    if name == OnlineWeighting.name:
        return OnlineWeighting(k, OnlineExpWeights())
    raise ValueError(f"unknown policy {name!r}")


# ───────────────────────── Estimator screen ─────────────────────────
def _forward_copy_pnl(forward: SuffStats, wallets) -> float:
    """Cheap point-in-time forward copy P&L proxy: the followed wallets' mean forward net edge
    ``(payoff - _eff)/_eff`` over their positions in the forward window (no ``pe-backtest``)."""
    fwd = forward[forward["wallet"].isin(wallets)]
    if fwd.empty:
        return 0.0
    return float(((fwd["payoff"] - fwd["_eff"]) / fwd["_eff"]).mean())


def _uniqueness_cached(in_sample, *, key, cache):
    """Memoize ``uniqueness_weights`` per ``key``. Within a single ``run_bakeoff`` the
    in-sample is fully determined by ``(criteria, as_of)`` — ``ss``, ``train_secs`` and
    ``horizon_secs`` are run-invariant (``BakeoffParams`` scalars, not grid axes), and the criteria
    slice + walk-forward split are deterministic in them — so ``screen_estimators`` and every config's
    ``run_trajectory`` otherwise recompute the SAME O(positions × segments) statistic up to
    ``n_grid × steps`` times. A per-run ``cache`` dict keyed on ``(criteria, as_of)`` collapses that
    to once per distinct in-sample, BIT-IDENTICALLY (same rows/order -> same positional weights, used
    read-only downstream). The cache MUST stay scoped to one ``run_bakeoff``; ``cache=None`` disables
    it for direct callers. Threads share a ``_SingleFlightCache`` to avoid duplicate
    computations. Serial callers and individual process workers can use private dictionaries.
    """
    if cache is None:
        return uniqueness_weights(in_sample)
    if hasattr(cache, "get_or_compute"):          # thread-safe single-flight (parallel run_bakeoff)
        return cache.get_or_compute(key, lambda: uniqueness_weights(in_sample))
    weights = cache.get(key)                       # back-compat: a plain dict (serial callers / tests)
    if weights is None:
        weights = uniqueness_weights(in_sample)
        cache[key] = weights
    return weights


def _score_cached(estimator, candidates, *, as_of, weights, key, cache):
    """``estimator.score`` memoized per ``key = (estimator, criteria, as_of)`` — mirrors
    :func:`_uniqueness_cached`. The ranking is a pure function of the candidate slice + ``as_of`` +
    ``weights``, all fixed by that triple; but the grid recomputes it once per ``(deflator × policy ×
    churn)`` config sharing the triple — 16x on the default 960-config grid (= 5 est × 12 criteria ×
    16), and the ``gu_koenker_npmle`` score alone is ~20x the cost of the other estimators (a 2000-iter
    EM). A per-run cache collapses that to once per distinct triple. ``weights`` is deliberately NOT in
    the key because the uniqueness memo fixes it for ``(criteria, as_of)``, so the
    triple already pins it. On a cache hit / store the cached frame is returned as a fresh ``.copy()``
    so the downstream ``apply_deflation_gate`` (per-config deflator) and policy step get an independent
    frame and cannot alias the shared entry — BIT-IDENTICAL to the uncached ``estimator.score`` (same
    values, dtypes, index). ``cache=None`` disables the memo and returns the fresh score directly
    (already a new frame each call); a thread-safe ``_SingleFlightCache`` (parallel seam) and a plain
    ``dict`` (serial) are both accepted, as for uniqueness. MUST stay scoped to one ``run_bakeoff``."""
    if cache is None:
        return estimator.score(candidates, as_of=as_of, weights=weights)
    if hasattr(cache, "get_or_compute"):           # thread-safe single-flight (parallel run_bakeoff)
        return cache.get_or_compute(
            key, lambda: estimator.score(candidates, as_of=as_of, weights=weights)).copy()
    cached = cache.get(key)                         # back-compat: a plain dict (serial callers / tests)
    if cached is None:
        cached = estimator.score(candidates, as_of=as_of, weights=weights)
        cache[key] = cached
    return cached.copy()


def _deflation_cached(scores, in_sample, deflator, *, n_trials, weights, key, cache):
    """Memoize ``apply_deflation_gate`` by estimator, criteria, cutoff, deflator and ``n_trials``. The gate's
    kept-wallet set is a pure function of ``(in_sample[criteria,as_of], scores.index, deflator,
    n_trials, weights)`` — all fixed by that key (``scores`` comes from the per-(estimator,criteria,as_of)
    score memo, so it is identical across the policy/churn configs that share the key, and
    ``n_trials = len(scores)`` with it) — so the grid recomputed the O(positions) DSR gate once per
    ``(policy x churn)`` combo (8x on the default grid). ``NO_DEFLATION`` is a cheap passthrough (not
    cached). Returns a ``.copy()`` so the policy step cannot alias the cached frame -> BIT-IDENTICAL to
    the uncached gate. ``cache=None`` disables; ``_SingleFlightCache`` / plain ``dict`` both accepted."""
    if deflator == NO_DEFLATION or cache is None:
        return apply_deflation_gate(scores, in_sample, deflator, n_trials=n_trials, weights=weights)
    if hasattr(cache, "get_or_compute"):
        return cache.get_or_compute(
            key, lambda: apply_deflation_gate(scores, in_sample, deflator,
                                              n_trials=n_trials, weights=weights)).copy()
    cached = cache.get(key)
    if cached is None:
        cached = apply_deflation_gate(scores, in_sample, deflator, n_trials=n_trials, weights=weights)
        cache[key] = cached
    return cached.copy()


def _screen_one_as_of(ss_c, as_of, estimators, criteria, train_secs, horizon_secs, k, uniqueness_cache):
    """Share one split and uniqueness calculation across estimators at each cutoff.
    Independent cutoffs can run concurrently. Returns
    ``{estimator_name: forward-copy P&L of its top-k pick}`` (a name absent = empty scores that as_of)."""
    in_sample, forward = split_walkforward(
        ss_c, as_of=as_of, train_secs=train_secs, horizon_secs=horizon_secs)
    if in_sample.empty or forward.empty:
        return {}
    eligible = eligible_wallets(in_sample, criteria, as_of=as_of)
    candidates = in_sample[in_sample["wallet"].isin(eligible)]           # label-preserving slice
    if candidates.empty:
        return {}
    weights = _uniqueness_cached(in_sample, key=(criteria, as_of), cache=uniqueness_cache)
    out = {}
    for name in estimators:
        scores = ESTIMATOR_REGISTRY[name]().score(candidates, as_of=as_of, weights=weights)
        if scores.empty:
            continue
        picked = scores.nsmallest(min(k, len(scores)), "rank").index
        out[name] = _forward_copy_pnl(forward, picked)
    return out


def _screen_as_of_chunk(as_of_chunk, estimators, criteria, train_secs, horizon_secs, k):
    """Process-pool worker: the screen's per-as_of scores for a chunk of as_of over the fork-inherited
    ``_PROCESS_SS`` (the criteria-sliced frame), with a private uniqueness cache. Returns
    ``{as_of: {name: fwd_pnl}}``; each as_of is an independent pure function, so the partition cannot
    change the result."""
    ss_c = _PROCESS_SS
    if ss_c is None:
        raise RuntimeError("_screen_as_of_chunk: _PROCESS_SS not set (fork inheritance failed)")
    uniq: dict = {}
    return {as_of: _screen_one_as_of(ss_c, as_of, estimators, criteria, train_secs, horizon_secs, k, uniq)
            for as_of in as_of_chunk}


def screen_estimators(ss: SuffStats, estimators: list, *, as_of_points: list,
                      train_secs: int, horizon_secs: int, k: int, keep: int,
                      criteria: "Criteria | None" = None,
                      uniqueness_cache: "dict | None" = None,
                      max_workers: int = 1, executor: str = "thread") -> list:
    """Rank estimators by mean forward copy P&L of their top-k picks. Return the best
    ``keep`` and retain ``t_stat_baseline``. The ranking is advisory because its direct
    payoff proxy differs from the realized plus CLOB-MTM horizon objective.

    Use the canonical criteria level with the same static filters and per-cutoff
    recency and MinTRL gates as the trajectories. ``criteria=None`` is permissive.

    The body is as_of-outer (split + uniqueness once per as_of) and, under ``executor="process"`` with
    ``max_workers > 1``, fans the independent as_of out over a fork pool sharing ``ss_c`` copy-on-write
    to parallelize full-universe screening. Results are bit-identical because each cutoff's
    per-estimator fwd P&L is a deterministic pure function, and the scoreboard is assembled in fixed
    estimator order (stable tie-break) then as_of order — never partition order."""
    if criteria is None:
        criteria = Criteria(0, float("inf"), 0.0, 1.0, 0.0, 0)
    ss_c = slice_by_criteria(ss, criteria)
    if max_workers and max_workers > 1 and executor == "process" and len(as_of_points) > 1:
        # Parallel only under the process executor (matching the trajectories: each worker has a
        # private uniqueness cache, as the per-criteria trajectory workers do — the parent's shared
        # cache is not populated by the screen in this mode, which is consistent since the process
        # trajectory workers recompute per-criteria anyway).
        global _PROCESS_SS
        chunks = [as_of_points[i::max_workers] for i in range(min(max_workers, len(as_of_points)))]
        ctx = multiprocessing.get_context("fork")
        per_as_of: dict = {}
        _PROCESS_SS = ss_c                                  # fork workers inherit ss_c COW
        try:
            with concurrent.futures.ProcessPoolExecutor(max_workers=max_workers, mp_context=ctx) as pool:
                futures = [pool.submit(_screen_as_of_chunk, c, estimators, criteria,
                                       train_secs, horizon_secs, k) for c in chunks if c]
                for fut in futures:
                    per_as_of.update(fut.result())
        finally:
            _PROCESS_SS = None
    else:
        # Serial (thread/serial executor): one shared uniqueness cache so the trajectories reuse the
        # screen's criteria[0] cold passes. Each cutoff shares a split across estimators.
        uniq = uniqueness_cache if uniqueness_cache is not None else {}
        per_as_of = {as_of: _screen_one_as_of(ss_c, as_of, estimators, criteria,
                                              train_secs, horizon_secs, k, uniq)
                     for as_of in as_of_points}
    # Aggregate in estimator order for stable ties and cutoff order for deterministic means.
    scoreboard = {}
    for name in estimators:
        fwd_pnls = [per_as_of[a][name] for a in as_of_points if name in per_as_of.get(a, {})]
        scoreboard[name] = float(np.mean(fwd_pnls)) if fwd_pnls else float("-inf")
    ranked = sorted(scoreboard, key=lambda n: scoreboard[n], reverse=True)
    survivors = ranked[:keep]
    if BASELINE_ESTIMATOR in estimators and BASELINE_ESTIMATOR not in survivors:
        survivors.append(BASELINE_ESTIMATOR)
    return survivors


# ───────────────────────── True-CLV coverage preflight ─────────────────────────
def true_clv_preflight(ss: SuffStats, *, views_present: bool, estimators,
                       coverage_warn_pct: "int | None" = None) -> "tuple[tuple, dict]":
    """Gate the ``true_clv`` estimator on real CLOB coverage so it cannot silently
    contribute an all-NaN ranking to the bake-off grid. Returns ``(filtered_estimators, report)``.

    Excludes ``true_clv`` (and flags it in ``report``) when it is requested AND either the CLOB views
    are absent (``views_present=False``) OR position-level ``true_clv_close`` coverage is below
    ``coverage_warn_pct``. The exclusion is VISIBLE — the estimator drops out of the pre-registered
    grid and the report carries a hard flag — never a silent all-NaN arm. Raises ``ValueError`` when
    the exclusion leaves NO estimator candidate, so the abort happens UPSTREAM of ``run_bakeoff``
    (before ``N_GRID`` is frozen). The run may continue for the remaining non-CLV estimators.

    ``coverage_warn_pct`` defaults to the canonical ``true_clv_coverage_warn_pct`` (``_GLOSSARY.md`` /
    ``suff_stats.TRUE_CLV_COVERAGE_WARN_PCT``); it is resolved lazily so importing ``bakeoff`` does not
    eagerly pull ``suff_stats``/duckdb. ``views_present`` is ``market_price_history`` AND
    ``token_conditions`` both registered. The coverage threshold has one canonical owner."""
    if coverage_warn_pct is None:
        from .suff_stats import TRUE_CLV_COVERAGE_WARN_PCT
        coverage_warn_pct = TRUE_CLV_COVERAGE_WARN_PCT
    ests = list(estimators)
    report = {"true_clv_requested": "true_clv" in ests, "true_clv_excluded": False, "reason": None,
              "views_present": bool(views_present), "coverage_pct": None,
              "coverage_warn_pct": int(coverage_warn_pct)}
    if "true_clv" not in ests:
        return tuple(ests), report
    total = int(len(ss))
    covered = (int(ss["true_clv_close"].notna().sum())
               if ("true_clv_close" in ss.columns and total) else 0)
    pct = (100 * covered // total) if total else 0
    report["coverage_pct"] = pct
    if not views_present:
        report["reason"] = "CLOB views absent (need market_price_history + token_conditions)"
    elif pct < coverage_warn_pct:
        report["reason"] = (f"true_clv_close coverage {pct}% < "
                            f"true_clv_coverage_warn_pct={coverage_warn_pct}%")
    if report["reason"] is not None:
        report["true_clv_excluded"] = True
        ests = [e for e in ests if e != "true_clv"]
        if not ests:
            raise ValueError(
                "true_clv preflight excluded the only estimator candidate "
                f"({report['reason']}); no estimator remains — enable the CLOB views or include a "
                "non-CLV estimator before freezing the grid")
    return tuple(ests), report


# ───────────────────────── Policy trajectory ─────────────────────────
def _churn(prev: FollowSet, follow: FollowSet) -> float:
    """Turnover charged per step = the POSITIVE-PART L1 weight movement
    ``Σ max(weight_followᵢ − weight_prevᵢ, 0)`` over the union of wallets (a wallet absent on a side
    has weight 0). This is the capital newly deployed into a new-or-larger position — the only move
    that incurs an entry cost under hold-to-resolution; a weight DECREASE / eviction halts new copies
    but is not itself charged.

    For hard sets with weight 1.0, turnover counts admissions. Incumbents and evictions
    contribute zero. ``policy_online_weighting`` normalizes total weight to the set size,
    matching hard-set mass. Increasing an incumbent's weight also deploys capital, so
    ``churn_cost`` is USD per unit of weight increase = USD per newly admitted/enlarged unit ($25)
    position, scale-consistent across both policy families."""
    p = prev.set_index("wallet")["weight"] if len(prev) else pd.Series(dtype=float)
    f = follow.set_index("wallet")["weight"] if len(follow) else pd.Series(dtype=float)
    return float(f.subtract(p, fill_value=0.0).clip(lower=0.0).sum())


@dataclass
class TrajectoryResult:
    """One configuration's per-period forward copy P&L net of churn and its final-cutoff
    followed set and scores. A final no-signal period clears both. Capture state during
    the trajectory because reapplying a stateful policy with empty history can change the set.
    """

    returns: pd.Series
    # ``final_follow`` and ``final_scores`` reflect the latest cutoff — the set the
    # config held entering the final period. They are the last non-empty real set ONLY while the run
    # ends on a live period; a no-signal FINAL cutoff leaves them EMPTY ("held nothing"), never a
    # fall-back to an earlier non-empty set. Captured during the run (a stateful policy's set cannot
    # be reproduced by a cold re-application at the latest ``as_of``).
    final_follow: FollowSet
    final_scores: WalletScores
    # Per-period CLOB forward-MTM coverage over the followed set — index =
    # as_of, columns = [open_at_horizon, marked_at_horizon, positions_in_window,
    # censored]. Empty when no MTM window is run. The harness surfaces coverage =
    # marked / open and the open-at-horizon fraction
    # open / positions_in_window per (config, period) beside the winner.
    coverage: pd.DataFrame = field(
        default_factory=lambda: pd.DataFrame(
            columns=["open_at_horizon", "marked_at_horizon", "positions_in_window", "censored"]))
    # Per-period resolved lags `resolved_at − as_of` (seconds, ≥ 0, with the
    # censored -1s are tallied in coverage["censored"], not here) for open-at-horizon
    # positions — the resolution-lag distribution. ADVISORY reporting only.
    lags_by_period: dict = field(default_factory=dict)
    # The final-step followed set's proxy/true CLV t-stat and per-source coverage form a diagnostic
    # carried alongside the realized-$ + MTM verdict (never an input to it). Computed in-trajectory
    # AFTER the P&L loop over the last-as_of in_sample split (the positional-weights contract frame);
    # honest sentinels (NaN t-stat / 0.0 coverage) for a never-live or no-signal-final config.
    proxy_clv_tstat: float = float("nan")
    proxy_clv_cov: float = 0.0
    true_clv_tstat: float = float("nan")
    true_clv_cov: float = 0.0


def run_trajectory(grid_point: GridPoint, ss: SuffStats, runner, *, as_of_points: list,
                   train_secs: int, horizon_secs: int, k: int,
                   displacement_margin: int, demoter_kwargs: "dict | None" = None,
                   flat_usd: float = 25.0,
                   uniqueness_cache: "dict | None" = None,
                   score_cache: "dict | None" = None,
                   deflation_cache: "dict | None" = None,
                   forward_criteria_filter: bool = False,
                   pre_sliced: bool = False) -> "TrajectoryResult":
    """Run one config as a full walk-forward trajectory; return its per-period forward copy P&L net
    of churn (indexed by ``as_of``) and the final-step followed set. The dependency
    ``set_t -> pe-backtest(set_t) -> live_pnl_t -> policy.step -> set_{t+1}`` requires sequential execution.

    A period with no eligible wallets, surviving signal or followed set earns ``0.0``.
    Recording this economic outcome keeps the evaluation panel independent of which
    challengers are included. ``select_winner_or_nogo`` excludes all-zero configurations
    from winning.

    Holding nothing also resets carry. ``prev`` returns to an empty set and the policy
    is rebuilt via ``build_policy`` (clearing online weights / incumbency) so a later re-entry pays
    full churn rather than inheriting the pre-gap set, and the final deliverable is cleared so a
    no-signal FINAL cutoff reports an empty set rather than stale history. ``live_pnl`` (realized-only
    evidence) is preserved across the gap; no synthetic P&L is fabricated for the no-signal period."""
    demoter = EmpiricalBernsteinDemoter(**(demoter_kwargs or {}))
    policy = build_policy(grid_point.policy, k=k, demoter=demoter,
                          displacement_margin=displacement_margin)
    estimator = ESTIMATOR_REGISTRY[grid_point.estimator]()
    # `pre_sliced` (OOC): `ss` is already exactly `slice_by_criteria(full, criteria)` (the worker
    # loaded that criteria's parquet slice), so skip the re-slice — it would otherwise COPY the whole
    # (already-filtered) frame again, doubling per-worker RAM. Bit-identical: same rows, same order.
    ss_c = ss if pre_sliced else slice_by_criteria(ss, grid_point.criteria)

    prev: FollowSet = pd.DataFrame({"wallet": [], "weight": []})
    live_pnl = pd.DataFrame(columns=_PNL_COLUMNS)
    returns = []
    final_follow: FollowSet = pd.DataFrame({"wallet": [], "weight": []})
    final_scores: WalletScores = pd.DataFrame(columns=["score", "rank"])
    coverage_rows: dict = {}                                          # as_of -> (open, marked, ...)
    lags_by_period: dict = {}                                         # as_of -> resolved lags
    # A run with no nonempty candidate slice never computes weights; initialize
    # here so post-loop CLV diagnostics short-circuit cleanly without UnboundLocalError.
    weights = None

    def _no_signal() -> None:
        # No holdings earn zero. NaN would discard the period across the entire grid and
        # make baseline returns depend on challenger membership. Reset online state and
        # incumbency so re-entry pays full churn, and clear the final deliverable so a
        # no-signal cutoff cannot expose a stale followed set.
        nonlocal prev, policy, final_follow, final_scores
        returns.append(0.0)
        prev = pd.DataFrame({"wallet": [], "weight": []})
        policy = build_policy(grid_point.policy, k=k, demoter=demoter,
                              displacement_margin=displacement_margin)
        final_follow = pd.DataFrame({"wallet": [], "weight": []})
        final_scores = pd.DataFrame(columns=["score", "rank"])

    for as_of in as_of_points:
        in_sample, _forward = split_walkforward(
            ss_c, as_of=as_of, train_secs=train_secs, horizon_secs=horizon_secs)
        eligible = eligible_wallets(in_sample, grid_point.criteria, as_of=as_of)
        candidates = in_sample[in_sample["wallet"].isin(eligible)]   # label-preserving slice
        if candidates.empty:
            _no_signal()                                             # no eligible set
            continue
        weights = _uniqueness_cached(                                # full-frame, aligned index
            in_sample, key=(grid_point.criteria, as_of), cache=uniqueness_cache)
        scores = _score_cached(                                      # memo across deflator/policy/churn
            estimator, candidates, as_of=as_of, weights=weights,
            key=(grid_point.estimator, grid_point.criteria, as_of), cache=score_cache)
        # Per-wallet deflation: n_trials = the CANDIDATE count being selected among (deflation.py
        # contract). The grid trial count belongs to grid-level validation.
        scores = _deflation_cached(                                  # memo across policy/churn (8x)
            scores, in_sample, grid_point.deflator, n_trials=len(scores), weights=weights,
            # n_trials in the key: the DSR null bar is O(log n_trials), so a cache entry must never be
            # reused for a different candidate count (today len(scores) is pinned by the score memo, but
            # keying it is robust if a future estimator's candidate set ever varies for the triple).
            key=(grid_point.estimator, grid_point.criteria, as_of, grid_point.deflator, len(scores)),
            cache=deflation_cache)
        if scores.empty:
            _no_signal()                                             # no surviving signal
            continue
        follow = policy.step(prev, scores, live_pnl, as_of=as_of)
        if follow.empty:
            _no_signal()                                             # policy holds nothing
            continue
        turnover = _churn(prev, follow)          # positive-part L1 weight movement

        # Pass the forward-MTM window so the binary marks still-open positions at
        # the horizon. The objective sums realized + unrealized (the MTM flow) over the window.
        # With forward_criteria_filter, pass this configuration's price band and TTR horizon.
        # Selection includes the upper TTR boundary. The subprocess receives whole hours.
        # Default off -> the legacy broad-copy eval (no TTR ceiling; pe-backtest's 0.85 cap; no floor).
        _crit = grid_point.criteria
        pnl = runner.run(
            list(follow["wallet"]), flat_usd=flat_usd,
            window=(as_of, as_of + horizon_secs),
            max_hours_to_expiry=(_crit.ttr_hours if forward_criteria_filter else None),
            min_signal_price=(_crit.price_min if forward_criteria_filter else None),
            max_signal_price=(_crit.price_max if forward_criteria_filter else None))
        window = pnl[(pnl["period_end"] > as_of) & (pnl["period_end"] <= as_of + horizon_secs)]
        is_mtm = window["is_horizon_mtm"].astype(bool)
        gross = _weighted_window_pnl(window, follow)                 # realized + unrealized
        returns.append(gross - grid_point.churn_cost * turnover)
        # The demoter's live_pnl accumulation stays realized-only (the Maurer-Pontil bound
        # assumes settled per-period P&L, and counts each row as a period) — drop the MTM rows.
        live_pnl = pd.concat([live_pnl, window[~is_mtm]], ignore_index=True)
        # Per-period MTM coverage and resolution-lag diagnostics cover the followed set (the
        # backtest ran exactly these wallets). `resolution_lags_secs` is a per-row list; flatten it
        # across the period's MTM rows, then split resolved (≥0) from censored (-1) lags.
        mtm_rows = window[is_mtm]
        period_lags = [x for arr in mtm_rows["resolution_lags_secs"]
                       if isinstance(arr, (list, tuple, np.ndarray)) for x in arr]
        resolved = [int(x) for x in period_lags if x >= 0]
        censored = sum(1 for x in period_lags if x < 0)
        coverage_rows[as_of] = {
            "open_at_horizon": int(mtm_rows["open_at_horizon"].sum()),
            "marked_at_horizon": int(mtm_rows["marked_at_horizon"].sum()),
            "positions_in_window": int(mtm_rows["positions_in_window"].sum()),
            "censored": censored,
        }
        lags_by_period[as_of] = resolved
        prev = follow
        final_follow, final_scores = follow, scores                 # a later no-signal cutoff clears both
    coverage = pd.DataFrame.from_dict(coverage_rows, orient="index") if coverage_rows else \
        pd.DataFrame(columns=["open_at_horizon", "marked_at_horizon", "positions_in_window", "censored"])
    # Compute CLV after returns are frozen so diagnostics cannot affect the verdict.
    # Weights exist after any nonempty candidate slice, even if no policy held wallets.
    # An empty final follow short-circuits before indexing potentially older weights.
    # A live final follow uses weights aligned to the final in-sample frame.
    clv = (clv_diagnostic(in_sample, final_follow, weights) if weights is not None
           else {"proxy_clv_tstat": float("nan"), "proxy_clv_cov": 0.0,
                 "true_clv_tstat": float("nan"), "true_clv_cov": 0.0})
    return TrajectoryResult(
        returns=pd.Series(returns, index=list(as_of_points), name=grid_point.key, dtype=float),
        final_follow=final_follow, final_scores=final_scores, coverage=coverage,
        lags_by_period=lags_by_period,
        proxy_clv_tstat=clv["proxy_clv_tstat"], proxy_clv_cov=clv["proxy_clv_cov"],
        true_clv_tstat=clv["true_clv_tstat"], true_clv_cov=clv["true_clv_cov"])


def _weighted_window_pnl(window: pd.DataFrame, follow: FollowSet) -> float:
    """Followed-set forward copy P&L over a window = sum_w weight_w x (realized + unrealized)_w.

    Include ``unrealized_pnl``, the CLOB forward mark-to-market *flow* the binary
    emits on the per-wallet horizon row (``is_horizon_mtm``). Day rows carry ``unrealized_pnl=0``
    and the horizon row carries ``realized_pnl=0``, so summing BOTH columns per wallet adds the
    marked open-position edge to the realized closes without double-counting. Without the MTM
    window the horizon rows are absent and ``unrealized_pnl`` is zero, leaving realized P&L only.
    """
    if window.empty or follow.empty:
        return 0.0
    per_wallet = window.groupby("wallet")[["realized_pnl", "unrealized_pnl"]].sum().sum(axis=1)
    weight = follow.set_index("wallet")["weight"]
    common = per_wallet.index.intersection(weight.index)
    if common.empty:
        return 0.0
    return float((per_wallet.loc[common] * weight.loc[common]).sum())


class _SubprocessRunnerFactory:
    """Picklable per-worker runner builder for the process executor. A thread-safe memo cannot cross a
    process boundary, so each worker gets its OWN ``MemoizingBacktestRunner`` over a
    ``SubprocessBacktestRunner`` with an isolated output dir (``<out_base>/w<worker_id>``)."""

    def __init__(self, binary: str, cache_path: str, out_base: str):
        self.binary = binary
        self.cache_path = cache_path
        self.out_base = out_base

    def __call__(self, worker_id: int):
        out = str(Path(self.out_base) / f"w{worker_id}")
        return MemoizingBacktestRunner(SubprocessBacktestRunner(self.binary, self.cache_path, out))


# Set in the parent before a fork pool is created so workers inherit a large read-only frame
# copy-on-write through it (NOT pickled — far too large to ship per worker), and reset in a `finally`.
# Two setters, never concurrently: `_run_trajectories_process` stores the full materialized `ss`;
# `screen_estimators` (process path) stores the criteria-sliced `ss_c`. Precondition: ONE `run_bakeoff`
# at a time per process, and the screen completes before the trajectories — the operator entrypoint is
# single-caller, so the two setters run sequentially; this module-global would race under concurrent
# `run_bakeoff` calls in the same process (none today), so no lock is taken.
_PROCESS_SS = None


def _run_trajectory_chunk(chunk, runner_factory, worker_id, kwargs, progress_dir=None):
    """Process-pool worker: run a chunk of grid points against the fork-inherited ``_PROCESS_SS`` with
    THIS worker's own runner (isolated output dir, private memo) and a private uniqueness cache.
    Returns ``(results, calls, lookups)``. Each trajectory is a deterministic pure function of
    ``(grid_point, ss, params)``, so which worker runs which chunk cannot change any result. Heartbeats
    each finished config to a per-worker ``progress.w<id>.jsonl`` so the run is observable across the
    fork boundary (the parent never sees individual configs in the process executor)."""
    ss = _PROCESS_SS
    if ss is None:
        raise RuntimeError("_run_trajectory_chunk: _PROCESS_SS not set (fork inheritance failed)")
    runner = runner_factory(worker_id)
    uniqueness: dict = {}                      # private, serial within the worker -> a plain dict suffices
    score: dict = {}                           # same: memo estimator scores across this criteria's configs
    deflation: dict = {}                       # same: memo the DSR gate across this criteria's configs
    results = {}
    for done, gp in enumerate(chunk, 1):
        results[gp.key] = run_trajectory(gp, ss, runner, uniqueness_cache=uniqueness,
                                         score_cache=score, deflation_cache=deflation, **kwargs)
        _log_progress(progress_dir, "config_done", worker=worker_id, config=gp.key,
                      done=done, chunk_total=len(chunk), _file=f"progress.w{worker_id}.jsonl")
    return results, runner.calls, runner.lookups


def _partition_by_criteria(grid: list) -> list:
    """Group grid points by criteria so each process worker OWNS one criteria's ``(criteria, as_of)``
    cold ``uniqueness_weights`` passes — computed once per worker, fully in parallel across workers
    (the GIL-bound scoring cost a thread pool cannot parallelise, and the dominant cost at scale).
    Insertion order = grid criteria order, so partitioning is deterministic; chunk order is irrelevant
    (results merge by key)."""
    groups: dict = {}
    for gp in grid:
        groups.setdefault(repr(gp.criteria), []).append(gp)
    return list(groups.values())


def _run_trajectories_process(grid, ss, runner, max_workers, runner_factory, kwargs, progress_dir=None):
    """Process executor: partition by criteria, fork workers sharing ``ss`` copy-on-write, gather and
    merge. Aggregate memo stats are summed back into the parent ``runner`` so ``run_bakeoff``'s
    ``backtest_calls`` still reports: ``total`` (lookups) is identical to serial, but ``distinct``
    (calls) can be HIGHER — per-worker memos cannot dedup an identical followed set ACROSS criteria
    (they run in different processes). BIT-IDENTICAL results to serial (pure trajectories; the matrix
    is rebuilt in grid order by the caller); only the dedup COUNT, never a return value, can differ."""
    global _PROCESS_SS
    kw = {k: v for k, v in kwargs.items()                               # each worker owns its own
          if k not in ("uniqueness_cache", "score_cache", "deflation_cache")}
    chunks = _partition_by_criteria(grid)
    ctx = multiprocessing.get_context("fork")
    results: dict = {}
    total_calls = total_lookups = 0
    _PROCESS_SS = ss                           # set BEFORE the pool: fork workers inherit it COW
    try:
        with concurrent.futures.ProcessPoolExecutor(max_workers=max_workers, mp_context=ctx) as pool:
            futs = [pool.submit(_run_trajectory_chunk, chunk, runner_factory, i, kw, progress_dir)
                    for i, chunk in enumerate(chunks)]
            for fut in futs:
                res, calls, lookups = fut.result()
                results.update(res)
                total_calls += calls
                total_lookups += lookups
    finally:
        _PROCESS_SS = None
    if hasattr(runner, "_cache"):              # surface the summed dedup via the parent's memo sink
        runner._cache.calls = total_calls
        runner._cache.lookups = total_lookups
    return results


# ───────────────────────── out-of-core process executor (parquet slice per criteria) ─────────────
def _ss_snapshot_write(ss: SuffStats, path: str) -> str:
    """OOC: write the materialized ``ss`` to a parquet snapshot so the process workers load only THEIR
    criteria slice (DuckDB predicate-pushdown) instead of fork-COW-sharing the full multi-GB frame —
    decoupling grid-phase RAM from universe size. A ``_row`` column pins the original frame order so a
    worker's ``ORDER BY _row`` slice is row-order-identical to the in-memory ``slice_by_criteria``,
    preserving the positional uniqueness weights (BIT-IDENTICAL results). Written via DuckDB ``COPY``
    (the repo's parquet convention — no pyarrow dependency)."""
    import duckdb

    # Shallow (copy-on-write) copy: pandas-3.0 CoW shares the column data, so this does NOT duplicate
    # the multi-GB frame — only the columns reassigned below allocate (a few string columns + `_row`),
    # keeping snapshot-write peak ≈ frame + a few GB rather than 2× the frame. `ss` itself is never
    # mutated (CoW protects it for the parent's downstream cpr / survivorship use).
    out = ss.copy(deep=False)
    # DuckDB's pandas scan rejects pandas-3.0 ``str``/``string`` dtype — cast every non-numeric column
    # to object (Python str), the VARCHAR-scannable form (mirrors duck_extract_positions's `universe`).
    for col in out.columns:
        if not pd.api.types.is_numeric_dtype(out[col]):
            out[col] = out[col].astype(object)
    out["_row"] = np.arange(len(out), dtype=np.int64)
    safe = str(path).replace("'", "''")
    con = duckdb.connect()
    try:
        con.register("_pe_ss_snapshot", out)
        con.execute(f"COPY _pe_ss_snapshot TO '{safe}' (FORMAT parquet)")
    finally:
        con.close()
    return path


def _load_criteria_slice(snapshot_path: str, criteria: Criteria, worker_id: int) -> pd.DataFrame:
    """OOC worker-side: load exactly ``slice_by_criteria(ss, criteria)`` from the parquet snapshot via
    DuckDB (the same TTR-horizon + price-band predicate), ``ORDER BY _row`` to restore the original
    frame order, with ``_row`` dropped. Each worker opens its own short-lived connection — no shared
    state across processes. ``preserve_insertion_order`` keeps the ORDER BY honoured.

    The connection's ``memory_limit`` (from ``PE_RANKER_DUCKDB_MEMORY_LIMIT``, default 2GB) and
    ``threads`` (2) are bounded so N concurrent fork workers don't each grab DuckDB's default 80%-RAM
    and oversubscribe on the ``ORDER BY`` sort — DuckDB spills the sort to disk under the cap instead.

    The spill goes to a **per-worker** ``temp_directory`` (``_duck_tmp_w{worker_id}`` beside the
    snapshot). Without this, concurrent fork workers all spill to DuckDB's default ``.tmp/`` in the cwd
    and race on the shared temp-block files — one worker deleting another's block raises an uncaught
    ``duckdb::IOException`` ("Could not remove file ... No such file or directory") that aborts the
    whole process pool."""
    import duckdb

    base = os.path.dirname(os.path.abspath(str(snapshot_path))) or "."
    tmp_dir = os.path.join(base, f"_duck_tmp_w{worker_id}")
    os.makedirs(tmp_dir, exist_ok=True)
    con = duckdb.connect()
    try:
        mem = os.environ.get("PE_RANKER_DUCKDB_MEMORY_LIMIT", "2GB").replace("'", "''")
        con.execute(f"SET memory_limit='{mem}';")
        con.execute("SET threads=2;")
        con.execute("SET preserve_insertion_order=true;")
        con.execute(f"SET temp_directory='{tmp_dir.replace(chr(39), chr(39) * 2)}';")
        return con.execute(
            "SELECT * EXCLUDE (_row) FROM read_parquet(?) "
            "WHERE (ttr_ref - entry_ts) <= ? AND price >= ? AND price <= ? ORDER BY _row",
            [str(snapshot_path), criteria.ttr_hours * 3600.0,
             criteria.price_min, criteria.price_max],
        ).df()
    finally:
        con.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)


def _run_trajectory_chunk_ooc(chunk, snapshot_path, runner_factory, worker_id, kwargs,
                              progress_dir=None):
    """OOC process worker: load THIS chunk's criteria slice from the parquet snapshot (a chunk is one
    criteria by ``_partition_by_criteria``) and run its configs — mirrors ``_run_trajectory_chunk`` but
    reads the slice from disk instead of the fork-inherited ``_PROCESS_SS``, so the full frame is never
    duplicated per worker. ``pre_sliced=True`` skips a redundant filter and frame copy
    inside ``run_trajectory``."""
    if not chunk:
        return {}, 0, 0
    ss_slice = _load_criteria_slice(snapshot_path, chunk[0].criteria, worker_id)
    runner = runner_factory(worker_id)
    uniqueness: dict = {}
    score: dict = {}
    deflation: dict = {}
    results = {}
    for done, gp in enumerate(chunk, 1):
        # pre_sliced=True: ss_slice IS this criteria's slice already — skip run_trajectory's redundant
        # re-slice (which would copy the whole filtered frame again, doubling per-worker RAM).
        results[gp.key] = run_trajectory(gp, ss_slice, runner, uniqueness_cache=uniqueness,
                                         score_cache=score, deflation_cache=deflation,
                                         pre_sliced=True, **kwargs)
        _log_progress(progress_dir, "config_done", worker=worker_id, config=gp.key,
                      done=done, chunk_total=len(chunk), _file=f"progress.w{worker_id}.jsonl")
    return results, runner.calls, runner.lookups


def _run_trajectories_process_ooc(grid, snapshot_path, runner, max_workers, runner_factory, kwargs,
                                  progress_dir=None):
    """OOC process executor: like ``_run_trajectories_process`` but each worker loads its criteria
    slice from ``snapshot_path`` (parquet) rather than the fork-inherited full frame — so the parent's
    ``ss`` is never COW-duplicated and the run scales to many workers on the full universe without OOM
    (grid-phase RAM ≈ workers × one criteria slice). BIT-IDENTICAL to the in-memory path: each slice is
    the same rows in the same ``_row`` order, and the matrix is rebuilt in grid order by the caller."""
    kw = {k: v for k, v in kwargs.items()
          if k not in ("uniqueness_cache", "score_cache", "deflation_cache")}
    chunks = _partition_by_criteria(grid)
    ctx = multiprocessing.get_context("fork")
    results: dict = {}
    total_calls = total_lookups = 0
    with concurrent.futures.ProcessPoolExecutor(max_workers=max_workers, mp_context=ctx) as pool:
        futs = [pool.submit(_run_trajectory_chunk_ooc, chunk, snapshot_path, runner_factory, i, kw,
                            progress_dir) for i, chunk in enumerate(chunks)]
        for fut in futs:
            res, calls, lookups = fut.result()
            results.update(res)
            total_calls += calls
            total_lookups += lookups
    if hasattr(runner, "_cache"):
        runner._cache.calls = total_calls
        runner._cache.lookups = total_lookups
    return results


def run_trajectories(grid: list, ss: SuffStats, runner, *, max_workers: int = 1,
                     executor: str = "thread", runner_factory=None,
                     **kwargs) -> "tuple[pd.DataFrame, dict]":
    """Run every grid point's trajectory. Returns ``(return_matrix, results)`` where
    ``return_matrix`` is the per-period return matrix (index = ``as_of``, columns = config keys) for
    grid-level validators. ``results`` maps configuration keys to ``TrajectoryResult`` values
    so the winner's frozen final-step followed set can be selected directly.

    ``max_workers > 1`` runs the (mutually independent) trajectories concurrently. Each
    ``run_trajectory`` stays sequential WITHIN itself (``set_t -> pe-backtest -> live_pnl -> policy ->
    set_{t+1}``); configs share no mutable state across the parallel boundary.

      * ``executor="thread"`` (default): one thread pool sharing the ``runner`` memo + ``uniqueness_cache``
        (thread-safe single-flight). The ``pe-backtest`` subprocess releases the GIL so backtests
        overlap, but the GIL serialises the Python scoring — so the ``uniqueness_weights`` cold passes
        (the dominant cost at scale) stay serial.
      * ``executor="process"``: a fork pool partitioned BY CRITERIA (``runner_factory`` builds a
        private runner per worker; ``ss`` is shared copy-on-write). This ALSO parallelises the cold
        passes — each worker owns one criteria's passes — so it is the lever for a Python-scoring-bound
        run; needs a ``runner_factory``.

    BIT-IDENTICAL to serial under either executor: each trajectory is a deterministic pure function of
    ``(grid_point, ss, params)``, the memo/uniqueness caches are pure-of-key, and the matrix columns
    are assembled in fixed GRID order below — never completion/partition order. ``max_workers <= 1`` is
    the original serial path."""
    progress_dir = kwargs.pop("progress_dir", None)        # logging sink, not a run_trajectory arg
    ss_snapshot = kwargs.pop("ss_snapshot", None)          # OOC: parquet slice source (process path)
    n_total = len(grid)
    if max_workers and max_workers > 1 and len(grid) > 1 and executor == "process":
        if runner_factory is None:
            raise ValueError("run_trajectories(executor='process') requires a runner_factory")
        if ss_snapshot is not None:
            # OOC: workers load per-criteria slices from the parquet snapshot (no 26GB COW fork).
            results = _run_trajectories_process_ooc(grid, ss_snapshot, runner, max_workers,
                                                    runner_factory, kwargs, progress_dir)
        else:
            results = _run_trajectories_process(grid, ss, runner, max_workers, runner_factory, kwargs,
                                                progress_dir)
    elif max_workers and max_workers > 1 and len(grid) > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {gp.key: pool.submit(run_trajectory, gp, ss, runner, **kwargs) for gp in grid}
            results = {}
            for done, (key, fut) in enumerate(futures.items(), 1):
                results[key] = fut.result()
                _log_progress(progress_dir, "config_done", config=key, done=done, total=n_total)
    else:
        results = {}
        for done, gp in enumerate(grid, 1):
            results[gp.key] = run_trajectory(gp, ss, runner, **kwargs)
            _log_progress(progress_dir, "config_done", config=gp.key, done=done, total=n_total)
    # Assemble in GRID order (not results-insertion / completion / partition order) so the column
    # order — and every downstream Validator that reads the matrix positionally — is identical across
    # serial / thread / process. (Iterate `grid` to make the invariant explicit.)
    return pd.DataFrame({gp.key: results[gp.key].returns for gp in grid}), results


# ───────────────────────── leaderboard + winner / NO-GO ─────────────────────────
def _config_moments(return_matrix: pd.DataFrame) -> pd.DataFrame:
    """Per-config performance: cumulative return, per-period Sharpe moments, and the mean/SE used
    as the AKM/MRSW/FCR 'arm' estimates."""
    rows = []
    for cfg in return_matrix.columns:
        series = return_matrix[cfg].to_numpy(dtype=float)
        n = series.size
        sd = series.std(ddof=1) if n > 1 else 0.0
        # Require `sd > _SD_FLOOR` because a near-constant config (sub-1e-9 float-noise
        # dispersion) would otherwise emit a spurious huge SR / tiny finite SE into the deflators and
        # the winner_uncertainty AKM CI. Treat sub-floor dispersion as undefined (se=inf, sr=0).
        se = sd / np.sqrt(n) if (n > 0 and sd > _SD_FLOOR) else np.inf
        rows.append((cfg, float(series.sum()), float(series.mean()),
                     float(series.mean() / sd) if sd > _SD_FLOOR else 0.0, n,
                     float(skew(series)) if n > 2 else 0.0,
                     float(kurtosis(series, fisher=False)) if n > 3 else 3.0, float(se)))
    return pd.DataFrame(rows, columns=["config", "cum_return", "mean", "sr", "n_obs",
                                       "skew", "kurt", "se"]).set_index("config")


def grid_deflate(return_matrix: pd.DataFrame, *, benchmark: str, n_grid: int,
                 n_trials_dsr: "int | None" = None, seed: int = 0) -> dict:
    """Apply grid-level multiple-testing corrections using Deflated Sharpe per config, PBO, Romano-Wolf,
    Hansen-SPA. Returns the assembled results.

    The two trial counts have separate meanings.
      * the scalar Deflated-Sharpe ``expected_max_sharpe`` bar takes the FULL pre-screen
        ``n_trials_dsr`` (every config the menu could have produced) — the honest multiplicity;
      * ``PBO`` / ``RomanoWolf`` / ``HansenSPA`` are bootstrap Validators over the matrix COLUMNS and
        structurally cannot reflect screened-out / unrun configs, so they take ``n_grid`` (the
        run-set columns, incl. the benchmark).
    The advisory screen leaves the full axes intact. Counts coincide for a full sweep,
    but confirmatory overrides score a subset while DSR retains full multiplicity.
    The true-CLV preflight applies before either count is frozen."""
    n_trials_dsr = n_grid if n_trials_dsr is None else n_trials_dsr
    moments = _config_moments(return_matrix)
    deflated = DeflatedSharpe().deflate(
        moments[["sr", "n_obs", "skew", "kurt"]], n_trials=n_trials_dsr, as_of=0)
    pbo = PBO().assess(return_matrix, n_configs=n_grid)
    romano = RomanoWolf(benchmark, seed=seed).assess(return_matrix, n_configs=n_grid)
    hansen = HansenSPA(benchmark, seed=seed).assess(return_matrix, n_configs=n_grid)
    return {"moments": moments, "deflated": deflated, "pbo": pbo,
            "romano_wolf": romano, "hansen_spa": hansen}


def wallet_persistence_cpr(ss: SuffStats, *, split_at: int) -> dict:
    """``brown_goetzmann_cpr`` premise check — do WALLETS persist? Each wallet's mean net edge
    ``(payoff - _eff)/_eff`` in the early period (``entry_ts < split_at``) vs the late period
    (``entry_ts >= split_at``); CPR > 1 at p < 0.05 => skilled wallets stay skilled => following is
    a viable premise for the persistence gate.
    Cross-sectional over the wallet universe — NOT a single config's time series."""
    early, late = ss[ss["entry_ts"] < split_at], ss[ss["entry_ts"] >= split_at]
    p1 = ((early["payoff"] - early["_eff"]) / early["_eff"]).groupby(early["wallet"]).mean()
    p2 = ((late["payoff"] - late["_eff"]) / late["_eff"]).groupby(late["wallet"]).mean()
    if len(p1) < 4 or len(p2) < 4:
        return {"go": False, "reason": "insufficient wallets per period for CPR"}
    return brown_goetzmann_cpr(p1, p2)


def winner_uncertainty(moments: pd.DataFrame, *, winner_config: "str | None" = None,
                       top_q: float = RANKER_FDR_Q) -> dict:
    """AKM/MRSW/FCR winner's-curse uncertainty on the config leaderboard (each config is an 'arm'
    with estimate = mean per-period return, SE from its dispersion). Reports the conditional
    median-unbiased estimate + CI for the winning config, the top-1 rank confidence set, and
    FCR-adjusted CIs for the selected (positive-mean) configs.

    ``winner_config`` points AKM inference at the configuration the bake-off awarded
    (highest cum-return among RW-superior), which need not be the mean-argmax (default). The caller
    passes the leaderboard WITH THE BASELINE DROPPED. A config with non-finite SE (zero/degenerate
    dispersion) cannot carry a conditional CI — handled explicitly rather than crashing."""
    finite = moments[np.isfinite(moments["se"]) & (moments["se"] > 0)]
    if finite.empty:
        return {"available": False}
    configs = list(finite.index)
    if winner_config is not None and winner_config not in configs:
        return {"available": True, "winner_config": winner_config, "akm": None,
                "note": "awarded winner has non-finite SE (degenerate dispersion); no conditional CI"}
    estimates = finite["mean"].to_numpy()
    ses = finite["se"].to_numpy()
    w_idx = configs.index(winner_config) if winner_config is not None else None
    akm = akm_inference_on_winners(estimates, ses, winner=w_idx)
    mrsw = mrsw_rank_cs(estimates, ses, tau=1)
    selected = estimates > 0
    fcr = fcr_selected_ci(estimates, ses, selected, q=top_q)
    return {
        "available": True,
        "winner_config": configs[akm["winner"]],
        "akm": akm,
        "mrsw_top1_cs": [configs[i] for i in mrsw.index[mrsw["in_top_tau_cs"]]],
        "fcr": fcr.assign(config=[configs[i] for i in fcr["index"]]),
    }


def _clean_return_matrix(return_matrix: pd.DataFrame, *,
                         baseline_key: str) -> "tuple[pd.DataFrame | None, dict]":
    """Drop all-NaN configurations and periods missing from any remaining configuration
    so PBO, RW and SPA receive a dense matrix. No-signal periods earn zero and remain
    in the panel. ``select_winner_or_nogo`` prevents all-zero configurations from winning.
    Returns ``(clean, info)``, or ``(None, info)`` with a ``reason`` when no verdict is
    supportable."""
    non_dead = return_matrix.dropna(axis=1, how="all")
    info = {"dropped_configs": [c for c in return_matrix.columns if c not in non_dead.columns]}
    if baseline_key not in non_dead.columns:
        info["reason"] = "baseline config produced no signal in any period"
        return None, info
    clean = non_dead.dropna(axis=0, how="any")
    info["dropped_periods"] = int(return_matrix.shape[0] - clean.shape[0])
    if clean.shape[0] < 2:
        info["reason"] = "insufficient periods after excluding no-signal periods (< 2)"
        return None, info
    if clean.shape[1] < 2:
        info["reason"] = "insufficient configs after excluding no-signal configs (< 2)"
        return None, info
    return clean, info


def select_winner_or_nogo(return_matrix: pd.DataFrame, *, baseline_key: str, n_grid: int,
                          n_grid_full: "int | None" = None, cpr: dict,
                          alpha: float = RANKER_FDR_Q, seed: int = 0,
                          min_periods: int = RANKER_MIN_PERIODS) -> dict:
    """A configuration is the recommended winner only if it beats
    ``t_stat_baseline`` on cumulative forward copy P&L net of churn, AND that margin survives
    grid-deflated significance (Romano-Wolf superior / Hansen-SPA at ``alpha`` / ``PBO`` below
    ``ranker_pbo_max``), AND the ``brown_goetzmann_cpr`` go-check passes. Otherwise the deliverable
    is an explicit NO-GO.

    After cleaning the panel, consider challengers in descending cumulative-return order.
    Award the first RW-superior challenger that beats the baseline. This excludes uncertified
    high-variance leaders. ``ranker_pbo_max`` and ``ranker_fdr_q`` govern the tests.
    The winner's grid-DSR is advisory.

    A verdict needs ``>= min_periods`` cleaned walk-forward cutoffs
    (``ranker_min_periods``) or it is an explicit insufficient-periods NO-GO — below that the
    bootstrap gates degenerate silently. The floor applies to the dense matrix AFTER no-signal
    cleaning (not the raw row count); the payload reports raw/clean/dropped period counts."""
    n_grid_full = n_grid if n_grid_full is None else n_grid_full
    # Apply the min_periods floor to the cleaned dense matrix (`_clean_return_matrix`
    # drops all-NaN configs and genuinely missing periods, while zero-return no-signal
    # rows remain) so too-short cleaned panels return an explicit insufficient-periods
    # NO-GO rather than degenerating downstream gates.
    raw_periods = int(return_matrix.shape[0])
    clean, info = _clean_return_matrix(return_matrix, baseline_key=baseline_key)
    dropped_periods = int(info.get("dropped_periods", 0))
    base = {"n_grid": n_grid, "n_grid_full_pre_screen": n_grid_full, "baseline_key": baseline_key,
            "cpr_go": bool(cpr.get("go", False)),
            "dropped_configs": info.get("dropped_configs", []),
            "dropped_periods": dropped_periods, "raw_periods": raw_periods,
            # clean_periods = raw - dropped on the paths where cleaning counted periods; None only when
            # cleaning stopped before counting because the baseline was absent or entirely NaN.
            "clean_periods": (raw_periods - dropped_periods if "dropped_periods" in info else None)}
    if clean is None:
        # Always carry a (here empty) leaderboard so the operator-run output writer is uniform.
        return {**base, "leaderboard": pd.DataFrame(), "winner": None, "status": "NO-GO",
                "reason": info["reason"]}
    clean_periods = int(clean.shape[0])
    base["clean_periods"] = clean_periods
    if clean_periods < min_periods:
        return {**base, "leaderboard": pd.DataFrame(), "winner": None, "status": "NO-GO",
                "reason": f"insufficient periods: {clean_periods} clean (of {raw_periods} raw, "
                          f"{dropped_periods} dropped as no-signal) < "
                          f"ranker_min_periods={min_periods} (raise --steps)"}

    deflation = grid_deflate(clean, benchmark=baseline_key, n_grid=n_grid,
                             n_trials_dsr=n_grid_full, seed=seed)
    moments = deflation["moments"]
    deflated = deflation["deflated"]
    baseline_cum = float(moments.loc[baseline_key, "cum_return"])
    challengers = moments.drop(index=baseline_key)
    pbo_val = float(deflation["pbo"]["pbo"].iloc[0])
    spa_val = float(deflation["hansen_spa"]["spa_pvalue_consistent"].iloc[0])
    decision = {
        **base, "baseline_cum_return": baseline_cum,
        "pbo": pbo_val, "hansen_spa_pvalue": spa_val,
        "leaderboard": moments.sort_values("cum_return", ascending=False),
    }
    if challengers.empty:
        return {**decision, "winner": None, "status": "NO-GO", "reason": "no challenger configs"}

    superior = set(deflation["romano_wolf"].loc[
        deflation["romano_wolf"]["beats_benchmark"], "config"])
    spa_ok = spa_val < alpha
    pbo_ok = pbo_val < RANKER_PBO_MAX            # NaN < x is False -> degenerate PBO fails safe
    # Award the highest-return RW-superior configuration that beats the baseline.
    winner = None
    for cfg in challengers.sort_values("cum_return", ascending=False).index:
        # An all-zero column can beat a losing baseline under RW/SPA without ever trading.
        # Keep zero returns in the panel but exclude such configurations from winning.
        if (clean[cfg] == 0.0).all():
            continue
        if float(moments.loc[cfg, "cum_return"]) > baseline_cum and cfg in superior:
            winner = cfg
            break
    if winner is not None and spa_ok and pbo_ok and decision["cpr_go"]:
        est_name = winner.split("|")[0]
        winner_dsr = float(deflated.loc[winner, "dsr"]) if winner in deflated.index else float("nan")
        baseline_estimator_win = est_name == BASELINE_ESTIMATOR
        return {**decision, "winner": winner, "status": "WINNER",
                "winner_estimator": est_name,
                # The baseline estimator can win with different deflation, policy, criteria or churn.
                "baseline_estimator_win": bool(baseline_estimator_win),
                # Grid-DSR is reported and flagged for review without gating the verdict.
                "winner_grid_dsr": winner_dsr,
                "grid_dsr_advisory_low": bool(not np.isnan(winner_dsr)
                                              and winner_dsr < RANKER_GRID_DSR_MIN),
                "uncertainty": winner_uncertainty(challengers, winner_config=winner),
                "reason": ("policy/criteria-only win (baseline estimator); RW-superior, "
                           "PBO/SPA clear, CPR go" if baseline_estimator_win
                           else "beats baseline, RW-superior, PBO/SPA clear, CPR go")}
    reason = []
    if winner is None:
        reason.append("no challenger is Romano-Wolf superior and beats baseline cum return")
    if not spa_ok:
        reason.append(f"Hansen-SPA p={spa_val:.3f} >= {alpha}")
    if not pbo_ok:
        reason.append("PBO undefined (degenerate leaderboard dispersion)" if np.isnan(pbo_val)
                      else f"PBO={pbo_val:.2f} >= {RANKER_PBO_MAX}")
    if not decision["cpr_go"]:
        reason.append("CPR no-go")
    return {**decision, "winner": None, "status": "NO-GO", "reason": "; ".join(reason)}


# ───────────────────────── Supabase paper_fills cross-check ─────────────────────────
def _parse_paper_fills_rows(rows: list, *, wallet_col: str, pnl_col: str) -> pd.DataFrame:
    """Coerce the Supabase REST JSON rows (numeric P&L arrives as strings) into the
    ``[wallet, realized_pnl]`` frame ``paper_fills_crosscheck`` consumes."""
    return pd.DataFrame({
        "wallet": [str(r[wallet_col]).lower() for r in rows],
        "realized_pnl": [float(r[pnl_col]) for r in rows],
    })


def fetch_paper_fills_realized_pnl(*, url_env: str = "SUPABASE_URL",
                                   key_env: str = "SUPABASE_SECRET_KEY",
                                   table: str = "wallet_live_stats",
                                   wallet_col: str = "wallet",
                                   pnl_col: str = "live_realized_pnl") -> pd.DataFrame:
    """Fetch per-wallet realized P&L from Supabase (the live cohort's precomputed
    ``wallet_live_stats`` view) via PostgREST + urllib — the same access pattern as
    ``push_ranking_to_supabase.py``. Returns ``[wallet, realized_pnl]`` for the cross-check.

    # Operator-only (needs creds); CI tests the parser on synthetic rows.
    """
    import urllib.request

    base = os.environ.get(url_env)
    key = os.environ.get(key_env)
    if not base or not key:
        raise ValueError(f"set {url_env} and {key_env} in env (.env) for the paper_fills fetch")
    url = f"{base.rstrip('/')}/rest/v1/{table}?select={wallet_col},{pnl_col}"
    req = urllib.request.Request(url, headers={
        "apikey": key, "Authorization": f"Bearer {key}", "Content-Type": "application/json",
    }, method="GET")
    with urllib.request.urlopen(req, timeout=30) as resp:        # noqa: S310 (trusted Supabase URL)
        rows = json.loads(resp.read())
    return _parse_paper_fills_rows(rows, wallet_col=wallet_col, pnl_col=pnl_col)


def _followed_frame(follow: FollowSet, scores: WalletScores) -> pd.DataFrame:
    """Build the cross-check frame from the followed set's wallets, left-joining
    rank/score metadata from ``scores`` when present. Identity is ``follow.wallet`` — a stateful
    policy can hold an incumbent that is ABSENT from the fresh ``scores``, and intersecting on
    ``scores`` would silently drop it from the live-loser check. One row per
    followed wallet; wallets absent from ``scores`` keep NaN rank/score but remain in the frame."""
    base = follow[["wallet"]].copy() if "wallet" in follow.columns else pd.DataFrame({"wallet": []})
    if scores is not None and not scores.empty:
        meta = scores.rename_axis("wallet").reset_index()        # wallet + score/rank columns
        base = base.merge(meta, on="wallet", how="left")         # left-join keeps absent-from-scores
    return base


def crosscheck_deliverable(follow: FollowSet, scores: WalletScores,
                           realized_pnl: pd.DataFrame) -> "tuple[pd.DataFrame, dict]":
    """Cross-check the deliverable's followed set against deployed paper realized P&L.
    By default ``realized_pnl`` comes from Supabase ``wallet_live_stats``, which full-outer-joins
    aggregated all-paper-fill statistics with ``latest_ranking`` (only realized P&L filters for
    settled fills, so unranked wallets with exclusively open fills and rank-only zero-fill wallets
    both appear). Wallet identity comes
    from ``follow.wallet`` with ``scores`` metadata left-joined, so a held incumbent missing
    from the fresh scores still appears in the check. Returns ``(crosscheck, summary)`` with
    ``overlap_count`` / ``overlap_fraction`` (vs ``len(follow)``) / ``n_follow`` / ``live_loser_flags``.

    HARD FAIL (raises ``ValueError``): a SUCCESSFUL live fetch (``realized_pnl`` already in hand) with
    a non-empty followed set but ZERO overlap is a verification failure — the deliverable wallets are
    entirely absent from the live cohort (identity/casing/source drift), NOT a clean zero-row result.
    A missing-credentials fetch is the caller's advisory skip, handled BEFORE this is called."""
    followed = _followed_frame(follow, scores)
    crosscheck = paper_fills_crosscheck(followed, realized_pnl)
    overlap_count = int(len(crosscheck))
    n_follow = int(len(follow))
    if n_follow > 0 and overlap_count == 0:
        raise ValueError(
            f"paper_fills cross-check FAILED: 0 of {n_follow} followed wallets overlap the live "
            "cohort after a successful fetch — deliverable/live identity drift (check wallet "
            "casing/source); not a clean zero-row result")
    summary = {
        "overlap_count": overlap_count, "n_follow": n_follow,
        "overlap_fraction": (overlap_count / n_follow if n_follow else 0.0),
        "live_loser_flags": int(crosscheck["disagree"].sum()) if not crosscheck.empty else 0,
    }
    return crosscheck, summary


# ───────────────────────── orchestrator ─────────────────────────
@dataclass
class BakeoffParams:
    """Walk-forward + sizing knobs shared across stages (the operator pins these per run)."""

    as_of_points: list
    train_secs: int
    horizon_secs: int
    k: int = 25
    screen_keep: int = 4
    displacement_margin: int = 5
    flat_usd: float = 25.0
    demoter_kwargs: dict = field(default_factory=dict)
    min_periods: int = RANKER_MIN_PERIODS    # minimum cleaned periods for a verdict
    max_backtests: int = RANKER_BAKEOFF_MAX_BACKTESTS  # n_grid_full × steps compute ceiling

    def __post_init__(self) -> None:
        # Forward P&L windows ``(as_of, as_of + horizon_secs]`` must not overlap across steps,
        # or the trajectory double-counts P&L and an incumbent's evidence periods.
        # Enforce that consecutive cutoffs are spaced by >= horizon_secs — the non-overlap invariant.
        # ``main`` spaces ``as_of_points`` by ``step_days``, so this rejects --step-days < --horizon-days.
        pts = sorted(self.as_of_points)
        gaps = [b - a for a, b in zip(pts, pts[1:])]
        if gaps and min(gaps) < self.horizon_secs:
            raise ValueError(
                f"overlapping forward windows: min as_of gap {min(gaps)}s < horizon_secs "
                f"{self.horizon_secs}s — space cutoffs by >= horizon (issue #436 B3 non-overlap "
                "invariant; raise --step-days to >= --horizon-days)")


def _log_progress(progress_dir, event: str, **fields) -> None:
    """Append one ``{ts, event, ...}`` JSON line to ``<progress_dir>/<file>.jsonl`` (default
    ``progress.jsonl``; pass ``_file=`` for a per-worker stream so concurrent process-pool workers don't
    interleave). No-op when ``progress_dir`` is falsy. A long run MUST be a ``tail -f`` — phase
    boundaries + per-config heartbeats with counts/elapsed — never a black box (the 'robust JSONL
    progress logging' rule). File-system errors are ignored. Other exceptions can propagate."""
    if not progress_dir:
        return
    fname = fields.pop("_file", "progress.jsonl")
    rec = {"ts": round(time.time(), 3), "event": event, **fields}
    try:
        with open(os.path.join(progress_dir, fname), "a") as fh:
            fh.write(json.dumps(rec, default=str) + "\n")
    except OSError:
        pass


def run_bakeoff(ss: SuffStats, runner, axes: BakeoffAxes, params: BakeoffParams, *,
                created_at: int = 0, seed: int = 0, max_workers: int = 1,
                executor: str = "thread", runner_factory=None,
                progress_dir: "str | None" = None, grid_override: "list | None" = None,
                forward_criteria_filter: bool = False, out_of_core: bool = False) -> dict:
    """Screen estimators, register the grid, evaluate trajectories and select a winner or NO-GO.
    The screen is advisory because its payoff proxy differs from realized plus CLOB-MTM P&L.
    The true-CLV preflight can exclude an estimator before registration. A grid override can
    reduce the scored set while preserving the full DSR multiplicity."""
    n_grid_full = len(axes.enumerate_grid())     # full trial count for DSR
    # Bound the full search before expensive work. Full grid size times cutoff count is
    # conservative because repeated backtests can share a memo and overrides can reduce
    # the scored set. The advisory screen never removes estimators.
    naive_backtests = n_grid_full * len(params.as_of_points)
    if naive_backtests > params.max_backtests:
        raise ValueError(
            f"bake-off grid too large: n_grid_full({n_grid_full}) × steps"
            f"({len(params.as_of_points)}) = {naive_backtests} naive backtests > "
            f"ranker_bakeoff_max_backtests={params.max_backtests}; narrow the criteria/churn sweep "
            "(fewer --ttr-hours/--bands/--min-trl levels) or raise the ceiling")
    # Criteria and cutoff determine the in-sample uniqueness weights. Serial and threaded
    # runs share a single-flight memo between screening and trajectories. Process workers
    # compute and cache their own weights.
    uniqueness_cache = _SingleFlightCache()
    score_cache = _SingleFlightCache()           # share scores across deflator, policy and churn levels
    deflation_cache = _SingleFlightCache()       # DSR keys also include deflator and candidate count
    # The screen is advisory because forward payoff differs from realized plus CLOB-MTM P&L.
    _log_progress(progress_dir, "screen_start", n_estimators=len(axes.estimators),
                  n_configs=n_grid_full, n_as_of=len(params.as_of_points),
                  executor=executor, workers=max_workers)
    _t_phase = time.time()
    screen_advisory = screen_estimators(
        ss, list(axes.estimators), as_of_points=params.as_of_points,
        train_secs=params.train_secs, horizon_secs=params.horizon_secs,
        k=params.k, keep=params.screen_keep, criteria=axes.criteria[0],   # canonical criteria
        uniqueness_cache=uniqueness_cache, max_workers=max_workers, executor=executor)
    _log_progress(progress_dir, "screen_done", secs=round(time.time() - _t_phase, 1),
                  survivors=screen_advisory)
    run_axes = axes                              # the screen preserves full axes even for a scored subset
    manifest = pre_register_grid(run_axes, created_at=created_at, grid_override=grid_override)
    baseline_key = _baseline_key(run_axes)        # validates the baseline ∈ the full pre-registered axes
    if grid_override is not None:
        # Override keys must be unique, include the baseline and belong to the full axes.
        # Otherwise the leaderboard could score configurations outside the DSR multiplicity.
        # DSR and the compute ceiling use the full post-preflight grid even when scoring a subset.
        full_keys = {g.key for g in run_axes.enumerate_grid()}
        ov_keys = [g.key for g in grid_override]
        missing = [k for k in ov_keys if k not in full_keys]
        if missing:
            raise ValueError(f"grid_override has {len(missing)} config(s) absent from the full axes, "
                             f"e.g. {missing[:3]} — every override config must be a pre-registered member")
        if len(set(ov_keys)) != len(ov_keys):
            raise ValueError("grid_override has duplicate config keys")
        if baseline_key not in set(ov_keys):
            raise ValueError(f"grid_override missing the baseline config {baseline_key!r}")
        grid = list(grid_override)
    else:
        grid = run_axes.enumerate_grid()
    grid_by_key = {g.key: g for g in grid}        # retain GridPoints so keys need no parsing
    memo_runner = MemoizingBacktestRunner(runner)   # reuse identical backtests within this run
    # For the process executor each worker needs its OWN runner (private memo + isolated output dir,
    # un-shareable across processes); derive a picklable factory from the SubprocessBacktestRunner.
    # Explicit `runner_factory` wins (tests inject a fake). `memo_runner` then only sinks the summed
    # dedup stats. The thread/serial path ignores the factory and shares `memo_runner` directly.
    rf = runner_factory
    if executor == "process" and rf is None:
        if not isinstance(runner, SubprocessBacktestRunner):
            raise ValueError("run_bakeoff(executor='process') needs a SubprocessBacktestRunner or an "
                             "explicit runner_factory")
        rf = _SubprocessRunnerFactory(runner.binary, runner.cache_path, str(runner.output_dir))
    # OOC: write the materialized frame to a parquet snapshot so the process workers load only their
    # criteria slice from disk instead of fork-COW-sharing the full multi-GB `ss` — the lever that lets
    # the full universe run at high --workers without OOM. Only when out_of_core AND the process
    # executor is in use; the parent keeps `ss` resident (for cpr / survivorship) but the workers never
    # touch it, so it is never duplicated. The thread/serial paths ignore the snapshot.
    ss_snapshot = None
    if out_of_core and executor == "process":
        if not progress_dir:
            raise ValueError("out_of_core=True requires progress_dir (the snapshot directory)")
        ss_snapshot = str(Path(progress_dir) / "ss_snapshot.parquet")
        _log_progress(progress_dir, "ss_snapshot_start", path=ss_snapshot, rows=int(len(ss)))
        _ss_snapshot_write(ss, ss_snapshot)
        _log_progress(progress_dir, "ss_snapshot_done", path=ss_snapshot)
    elif out_of_core:
        # out_of_core only takes effect on the process executor (it bounds the fork's per-worker RAM);
        # warn loudly rather than silently no-op on the thread/serial paths.
        print(f"WARN: out_of_core=True has NO effect with executor={executor!r} (process only); "
              "the in-memory frame is used as-is.")
    _log_progress(progress_dir, "grid_start", n_configs=len(grid),
                  n_as_of=len(params.as_of_points), executor=executor, workers=max_workers)
    _t_phase = time.time()
    return_matrix, results = run_trajectories(
        grid, ss, memo_runner, max_workers=max_workers, executor=executor, runner_factory=rf,
        as_of_points=params.as_of_points,
        train_secs=params.train_secs, horizon_secs=params.horizon_secs,
        k=params.k, displacement_margin=params.displacement_margin,
        demoter_kwargs=params.demoter_kwargs, flat_usd=params.flat_usd,
        uniqueness_cache=uniqueness_cache, score_cache=score_cache,
        deflation_cache=deflation_cache, progress_dir=progress_dir,
        forward_criteria_filter=forward_criteria_filter, ss_snapshot=ss_snapshot)
    _log_progress(progress_dir, "grid_done", secs=round(time.time() - _t_phase, 1),
                  n_configs=len(grid))
    _t_phase = time.time()
    split_at = int(np.median(params.as_of_points))
    cpr = wallet_persistence_cpr(ss, split_at=split_at)
    decision = select_winner_or_nogo(
        return_matrix, baseline_key=baseline_key, n_grid=manifest["n_grid"],
        n_grid_full=n_grid_full, cpr=cpr, seed=seed, min_periods=params.min_periods)
    # Attach the CLV diagnostic after the verdict so it cannot influence selection, since
    # select_winner_or_nogo received only `return_matrix` + scalars, never these per-config CLV
    # fields. Index-preserving DataFrame.join (NOT pd.merge: merge would drop the config-key index
    # and can reorder rows). The leaderboard is empty on the clean-is-None / insufficient-periods
    # NO-GO paths (guarded); the winner's entry feeds decision["clv_diagnostic"], None on no-winner.
    clv_cols = pd.DataFrame(
        {key: {"proxy_clv_tstat": r.proxy_clv_tstat, "proxy_clv_cov": r.proxy_clv_cov,
               "true_clv_tstat": r.true_clv_tstat, "true_clv_cov": r.true_clv_cov}
         for key, r in results.items()}).T
    if not decision["leaderboard"].empty:
        decision["leaderboard"] = decision["leaderboard"].join(clv_cols)
    winner_cfg = decision.get("winner")
    decision["clv_diagnostic"] = (clv_cols.loc[winner_cfg].to_dict()
                                  if winner_cfg is not None and winner_cfg in clv_cols.index else None)
    _log_progress(progress_dir, "honesty_done", secs=round(time.time() - _t_phase, 1),
                  status=decision.get("status"), winner=decision.get("winner"))
    # The deliverable is the winning trajectory's frozen final-step followed set (the set
    # the winner actually rode), selected directly from the captured results — never a cold re-score
    # at the latest as_of (which degenerates stateful policies). Falls back to the baseline on NO-GO.
    winner_key = decision["winner"] or baseline_key
    winner_res = results.get(winner_key)
    deliverable = {
        "winner_key": winner_key,
        "grid_point": grid_by_key.get(winner_key),
        "follow": winner_res.final_follow if winner_res is not None
        else pd.DataFrame({"wallet": [], "weight": []}),
        "scores": winner_res.final_scores if winner_res is not None
        else pd.DataFrame(columns=["score", "rank"]),
    }
    # MTM coverage counts marked positions divided by open positions. Uncovered positions
    # contribute zero to MTM. Report totals for every configuration and period detail for
    # the selected trajectory, using the baseline on NO-GO.
    def _cov_total(res, col):
        return (int(res.coverage[col].sum())
                if (not res.coverage.empty and col in res.coverage.columns) else 0)

    def _config_overall(res):
        # Include the open-at-horizon fraction (open / positions_in_window) and resolution-lag
        # distribution over the config's whole trajectory.
        open_n = _cov_total(res, "open_at_horizon")
        positions = _cov_total(res, "positions_in_window")
        resolved = [x for lags in res.lags_by_period.values() for x in lags]
        return {
            "open_at_horizon": open_n,
            "marked_at_horizon": _cov_total(res, "marked_at_horizon"),
            "positions_in_window": positions,
            "open_at_horizon_frac": (open_n / positions if positions else None),
            "resolution_lag": _lag_distribution(resolved, _cov_total(res, "censored")),
        }

    def _period_detail(idx, r, resolved):
        open_n, positions = int(r["open_at_horizon"]), int(r["positions_in_window"])
        return {
            "as_of": int(idx),
            "open_at_horizon": open_n,
            "marked_at_horizon": int(r["marked_at_horizon"]),
            "positions_in_window": positions,
            "open_at_horizon_frac": (open_n / positions if positions else None),
            "resolution_lag": _lag_distribution(resolved, int(r["censored"])),
        }

    mtm_coverage = {
        "by_config_overall": {key: _config_overall(res) for key, res in results.items()},
        "winner_by_period": (
            [_period_detail(idx, r, winner_res.lags_by_period.get(int(idx), []))
             for idx, r in winner_res.coverage.iterrows()]
            if winner_res is not None and not winner_res.coverage.empty else []),
    }
    return {"manifest": manifest, "survivors": screen_advisory, "return_matrix": return_matrix,
            "cpr": cpr, "decision": decision, "deliverable": deliverable,
            "mtm_coverage": mtm_coverage,
            # Compare successful backtest computations with memo lookups to measure actual reuse.
            "backtest_calls": {"distinct": memo_runner.calls, "total": memo_runner.lookups,
                               "naive_ceiling": naive_backtests}}


def _baseline_key(axes: BakeoffAxes) -> str:
    """The §Acceptance benchmark config (t_stat_baseline + full-rerank + no deflation + the first
    criteria/churn level). Must be present in the pre-registered grid — asserted so a misconfigured
    axis set fails loudly rather than silently scoring against a missing benchmark."""
    key = GridPoint(BASELINE_ESTIMATOR, NO_DEFLATION, BASELINE_POLICY,
                    axes.criteria[0], axes.churn_costs[0]).key
    if key not in {g.key for g in axes.enumerate_grid()}:
        raise ValueError("baseline config absent from the grid: axes must include "
                         f"{BASELINE_ESTIMATOR}/{NO_DEFLATION}/{BASELINE_POLICY}")
    return key


def _git_sha() -> str:
    """Record the repository HEAD SHA for the confirmatory run's audit trail (the committed
    ``confirmatory_grid.py`` is the pre-registration; the SHA ties the run to it). Degrades
    gracefully to ``"unknown"`` (or a ``-dirty`` suffix on an uncommitted tree) rather than aborting
    the run if ``git`` is unavailable or the call fails — the audit field stays honest either way."""
    try:
        sha = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True,
                             check=True).stdout.strip()
        dirty = subprocess.run(["git", "status", "--porcelain"], capture_output=True,
                               text=True, check=True).stdout.strip()
        return f"{sha}-dirty" if dirty else sha
    except Exception:
        return "unknown"


def _parse_band(s: str) -> "tuple[float, float]":
    """Parse a ``lo:hi`` entry-band CLI level into a ``(price_min, price_max)`` pair."""
    lo, sep, hi = s.partition(":")
    if not sep:
        raise argparse.ArgumentTypeError(f"band {s!r} must be 'lo:hi' (e.g. 0.15:0.85)")
    return (float(lo), float(hi))


def _positive_workers(s: str) -> int:
    """Parse ``--workers`` and fail FAST (at argparse, before the expensive materialize — like
    ``--bands``/``--engine``) on a nonsensical value, rather than silently falling back to serial."""
    n = int(s)
    if n < 1:
        raise argparse.ArgumentTypeError(f"--workers must be >= 1 (1 = serial), got {n}")
    return n


def _build_arg_parser() -> argparse.ArgumentParser:
    """Parse the operator CLI. ``--engine`` selects the ranker_duck engine mode and
    defaults to ``duck`` because ``suff_stats.materialize`` requires a DuckDB connection.
    ``--cache`` supplies the trade-cache path to ``pe-backtest``. Passing it as an
    engine selector could yield a missing connection at materialization."""
    ap = argparse.ArgumentParser(description="issue #421 ranker bake-off (operator run)")
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--pe-backtest", required=True, help="path to the pe-backtest binary")
    ap.add_argument("--cache", required=True,
                    help="path to wallet_cache.db (forwarded to pe-backtest as the trade cache)")
    ap.add_argument("--engine", default="duck", choices=("duck", "auto", "sqlite"),
                    help="ranker_duck engine mode for the suff_stats snapshot (default: duck — the "
                         "bake-off requires the Parquet engine)")
    ap.add_argument("--parquet-dir", default=None,
                    help="Parquet snapshot directory (default: ranker_duck's data/parquet, "
                         "overridable via PE_RANKER_PARQUET_DIR)")
    ap.add_argument("--train-days", type=int, default=180)
    ap.add_argument("--horizon-days", type=int, default=30,
                    help="forward window length (days); --step-days must be >= this so forward "
                         "windows do not overlap (issue #436 B3 non-overlap invariant)")
    ap.add_argument("--steps", type=int, default=24,
                    help="walk-forward cutoffs; >= ranker_min_periods (24) for a trustworthy "
                         "PBO/RW/SPA/DSR verdict (issue #436 B4)")
    ap.add_argument("--step-days", type=int, default=30)
    ap.add_argument("--start-unix", type=int, required=True)
    # Put defaults first so criteria[0] supplies the screen and baseline. Narrowing the levels
    # bounds the search cost. The v1 estimators do not consume half_life.
    ap.add_argument("--ttr-hours", type=float, nargs="+", default=list(TTR_HOURS_LEVELS),
                    help="criteria sweep: TTR horizons (hours); default '72 24 48' (72h canonical)")
    ap.add_argument("--bands", type=_parse_band, nargs="+", default=list(PRICE_BANDS),
                    help="criteria sweep: entry bands as lo:hi; default '0.15:0.85 0.30:0.70'")
    ap.add_argument("--min-trl", type=int, nargs="+", default=list(MIN_TRL_LEVELS),
                    help="criteria sweep: ranker_min_trl levels; default '0 20' (0 = no gate)")
    ap.add_argument("--churn-cost", type=float, default=RANKER_CHURN_COST_USD,
                    help="D3: per-admission copy cost USD, swept as {0, this}; "
                         "default ranker_churn_cost_usd (0.75)")
    # Bound the candidate universe and policy sweep so the run is tractable on a constrained
    # box. All default to the committed full-universe / all-4-policy behaviour.
    ap.add_argument("--max-wallets", type=int, default=None,
                    help="cap the candidate universe to the top-N most-active wallets within the "
                         "position band (default: no cap -> full universe; #451)")
    ap.add_argument("--universe-pos-min", type=int, default=None,
                    help="keep only wallets with >= this many first-buy positions (drops the noise "
                         "tail; default: no floor)")
    ap.add_argument("--universe-pos-max", type=int, default=None,
                    help="keep only wallets with <= this many first-buy positions (drops hyperactive "
                         "uncopyable bots; default: no cap)")
    _all_policies = [FullRerank.name, KnockoutBackfill.name,
                     HybridDisplacement.name, OnlineWeighting.name]
    ap.add_argument("--policies", nargs="+", choices=_all_policies, default=list(_all_policies),
                    help="set-transition policy names to sweep (default: all 4; fewer = far fewer "
                         "distinct backtests for a tractable run). A bad name fails fast at argparse "
                         "rather than after the expensive materialize, like --engine.")
    ap.add_argument("--workers", type=_positive_workers, default=1,
                    help="parallel trajectory workers (thread pool). 1 = serial (default). >1 runs the "
                         "mutually-independent configs concurrently — results are BIT-IDENTICAL (the "
                         "pe-backtest subprocess dominates and releases the GIL). Recommend "
                         "~min(16, cores-2) on a dedicated box; the Python scoring is GIL-serialised so "
                         "the realised speedup is ~2x on a large universe, more on a smaller pool.")
    ap.add_argument("--executor", choices=("thread", "process"), default="thread",
                    help="parallelism backend for --workers>1 (applies to BOTH the 8a estimator screen "
                         "and the trajectory grid). 'thread' (default): shared memo, GIL serialises the "
                         "uniqueness_weights cold passes (~2x). 'process': a fork pool (screen fanned "
                         "over as_of; trajectories partitioned by criteria) that ALSO parallelises the "
                         "cold passes (the dominant Python cost on a large universe) — the fastest path "
                         "for the full grid. BIT-IDENTICAL to serial either way; needs the real "
                         "pe-backtest (each trajectory worker gets an isolated output dir).")
    # Confirmatory small-grid mode and related options.
    ap.add_argument("--confirmatory", action="store_true",
                    help="#466: run the pre-registered 13-config MinTRL-20 confirmatory grid "
                         "(scripts/ranker/confirmatory_grid.py) instead of the full cartesian sweep. "
                         "The honest Deflated-Sharpe multiplicity stays the full pre-screen "
                         "n_grid_full (960 on a full-coverage cache); PBO/RW/SPA run on the 13-config "
                         "matrix. Records git_sha + confirmatory provenance in manifest.json and a "
                         "clv_diagnostic.json. CEILING: the compute cap gates on the FULL 960 axes, so "
                         "--steps must be <= 31 (960×32 > ranker_bakeoff_max_backtests); raise "
                         "--max-backtests to go higher. Use --min-periods 6 for this family.")
    ap.add_argument("--min-periods", type=int, default=RANKER_MIN_PERIODS,
                    help="verdict floor: clean walk-forward cutoffs required before the bootstrap "
                         "panel is trusted (ranker_min_periods, default 24). Pass 6 for the "
                         "confirmatory MinTRL-20 family — a PRE-REGISTERED floor: a value above the "
                         "realized clean count self-forces an honest insufficient-periods NO-GO.")
    ap.add_argument("--max-backtests", type=int, default=RANKER_BAKEOFF_MAX_BACKTESTS,
                    help="compute ceiling: n_grid_full × steps may not exceed this "
                         "(ranker_bakeoff_max_backtests, default 30000). The escape hatch for "
                         "--steps > 31 under --confirmatory (the ceiling gates on the full 960 axes).")
    ap.add_argument("--no-materialize-concurrency", action="store_true",
                    help="skip the per-wallet c_t concurrency column in suff_stats.materialize "
                         "(bit-identical; pure wall-clock win on the full-universe run).")
    ap.add_argument("--forward-criteria-filter", action="store_true",
                    help="#466 follow-up: confine each config's FORWARD copy to its criteria TTR + "
                         "price band (so a wallet selected on its <ttr_hours, in-band first-buys is "
                         "copied forward only on such trades — selection and deployment use the SAME "
                         "filter). Default OFF = the legacy broad-copy eval (no TTR ceiling on copies; "
                         "pe-backtest's 0.85 cap; no lower band), which matches run17/run18. Requires a "
                         "pe-backtest with PE_BACKTEST_MIN_SIGNAL_PRICE support (this PR).")
    ap.add_argument("--duckdb-memory-limit", default=None,
                    help="DuckDB working-set ceiling for the suff_stats materialize (e.g. '16GB', "
                         "'75%%'); sets PE_RANKER_DUCKDB_MEMORY_LIMIT before the engine opens. DuckDB "
                         "spills to disk above it, so a low value bounds Phase-A RAM on the full "
                         "universe at the cost of more disk I/O. Default: the env var / 8GB.")
    ap.add_argument("--out-of-core", action="store_true",
                    help="grid-phase memory: with --executor process, write the materialized frame to a "
                         "parquet snapshot (<out-dir>/ss_snapshot.parquet) and have each worker load "
                         "only ITS criteria slice from disk instead of fork-COW-sharing the full "
                         "multi-GB frame — so RAM scales with one criteria slice, not the universe, and "
                         "the full [20,inf] universe runs at high --workers without OOM. BIT-IDENTICAL "
                         "(ORDER BY _row preserves frame order). No effect without --executor process.")
    return ap


def _open_engine(args: argparse.Namespace):
    """Open the DuckDB/Parquet engine the bake-off requires (``--engine`` is ``ranker_duck``'s
    ``force`` mode, default ``duck``; ``--parquet-dir`` optional). Passes the engine MODE to
    ``ranker_duck.get_engine``. The ``--cache`` path belongs to the backtest subprocess.

    ``get_engine`` returns ``None`` for ``--engine sqlite`` (always) or ``--engine auto`` with a
    stale/absent snapshot; the bake-off has no SQLite path (``suff_stats.materialize`` needs a live
    connection), so fail loudly here rather than crash later in ``materialize(None)``."""
    import ranker_duck  # lazy import keeps DuckDB optional for callers that only use the helpers

    con = ranker_duck.get_engine(args.engine, args.parquet_dir)
    if con is None:
        raise SystemExit(
            f"bake-off requires a DuckDB/Parquet engine but --engine={args.engine} yielded none "
            "(SQLite has no suff_stats path); use --engine duck after running "
            "scripts/export_trades_parquet.py to (re)build the snapshot"
        )
    return con


def bounded_universe(con, *, pos_min: "int | None" = None, pos_max: "int | None" = None,
                     max_wallets: "int | None" = None) -> "list | None":
    """Return a bounded candidate shortlist or ``None`` for the full universe.
    To limit materialization memory, count distinct (market, outcome) pairs across all
    trades for each wallet. Apply the inclusive position bounds and optionally retain
    the top ``max_wallets`` by that count. Queries the engine's ``trades``
    view; returns ``wallet_hex`` strings (the materialize universe contract)."""
    if pos_min is None and pos_max is None and max_wallets is None:
        return None
    lo = 0 if pos_min is None else int(pos_min)
    hi = (2 ** 63 - 1) if pos_max is None else int(pos_max)
    # `wallet_hex` tiebreaks the activity sort so the top-N membership is DETERMINISTIC across runs
    # (positions can tie at the LIMIT boundary; the bake-off is reproducible by contract).
    cap = f"ORDER BY positions DESC, wallet_hex LIMIT {int(max_wallets)}" if max_wallets else ""
    rows = con.execute(
        "SELECT wallet_hex FROM (SELECT wallet_hex, "
        "count(DISTINCT (market_id, outcome_id)) AS positions FROM trades GROUP BY wallet_hex) "
        f"WHERE positions BETWEEN {lo} AND {hi} {cap}"
    ).fetchall()
    return [r[0] for r in rows]


def main() -> None:  # pragma: no cover (operator entry; CI exercises the stage functions)
    """Operator entry: materialize suff_stats from the cache, run the bake-off against the real
    ``pe-backtest``, write the leaderboard / manifest / decision, cross-check ``paper_fills``."""
    import time

    from . import suff_stats as suff_stats_mod

    args = _build_arg_parser().parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    if args.duckdb_memory_limit:        # bound the DuckDB working set before the engine opens
        os.environ["PE_RANKER_DUCKDB_MEMORY_LIMIT"] = args.duckdb_memory_limit
    con = _open_engine(args)
    # Bound the candidate universe when full materialization would exceed memory.
    # None retains the full universe.
    universe = bounded_universe(con, pos_min=args.universe_pos_min,
                                pos_max=args.universe_pos_max, max_wallets=args.max_wallets)
    if universe is not None:
        print(f"candidate universe bounded to {len(universe):,} wallets "
              f"(positions in [{args.universe_pos_min}, {args.universe_pos_max}]"
              f"{f', top {args.max_wallets} by activity' if args.max_wallets else ''})")
    _log_progress(str(out_dir), "materialize_start", n_wallets=(len(universe) if universe else None))
    _t_mat = time.time()
    ss = suff_stats_mod.materialize(con, wallets=universe,
                                    with_concurrency=not args.no_materialize_concurrency)
    _log_progress(str(out_dir), "materialize_done", secs=round(time.time() - _t_mat, 1),
                  n_positions=len(ss), n_wallets=int(ss["wallet"].nunique()))

    day = 86_400
    as_of_points = [args.start_unix + i * args.step_days * day for i in range(args.steps)]
    params = BakeoffParams(as_of_points=as_of_points, train_secs=args.train_days * day,
                           horizon_secs=args.horizon_days * day,
                           min_periods=args.min_periods, max_backtests=args.max_backtests)
    # Run the true-CLV preflight before freezing the grid. Exclude `true_clv` from the
    # estimator axis when the CLOB views are absent or position-level `true_clv_close` coverage is
    # below `true_clv_coverage_warn_pct`, so it cannot contribute a silent all-NaN arm; abort if the
    # exclusion leaves no estimator. The exclusion is visible in true_clv_preflight.json + decision.
    clv_views = (suff_stats_mod._relation_exists(con, "market_price_history")
                 and suff_stats_mod._relation_exists(con, "token_conditions"))
    estimators, clv_preflight = true_clv_preflight(
        ss, views_present=clv_views, estimators=tuple(ESTIMATOR_REGISTRY))
    # The full axes determine pre-screen DSR multiplicity. A normal run
    # honours the operator's CLI sweep levels; the confirmatory path forces the committed full default.
    axes = build_default_axes(args, estimators=estimators)
    # Confirmatory mode retains full post-preflight multiplicity for DSR and scores the
    # registered subset that survives the coverage preflight.
    grid_override = None
    if args.confirmatory:
        from .confirmatory_grid import (build_confirmatory_axes, build_confirmatory_grid,
                                        validate_confirmatory_grid)
        axes = build_confirmatory_axes(estimators)        # full default sweep on the post-preflight tuple
        grid_override = build_confirmatory_grid()
        if clv_preflight["true_clv_excluded"]:
            # Low-coverage cache (<30% true_clv): the 4 true_clv challengers fell out of `axes`, so the
            # membership check would ValueError on them — filter them out and verdict on the survivors.
            full_keys = {g.key for g in axes.enumerate_grid()}
            before = len(grid_override)
            grid_override = [g for g in grid_override if g.key in full_keys]
            print(f"WARN --confirmatory: true_clv EXCLUDED by preflight "
                  f"({clv_preflight['reason']}); filtered grid_override {before} -> "
                  f"{len(grid_override)} configs (verdict on the survivors, not 13)")
        else:
            validate_confirmatory_grid(axes)              # full 13-member integrity check
    runner = SubprocessBacktestRunner(args.pe_backtest, args.cache, str(out_dir / "bt"))
    result = run_bakeoff(ss, runner, axes, params, created_at=int(time.time()),
                         max_workers=args.workers, executor=args.executor,
                         progress_dir=str(out_dir), grid_override=grid_override,
                         forward_criteria_filter=args.forward_criteria_filter,
                         out_of_core=args.out_of_core)
    # Record whether forward copying used the selection criteria so the verdict is
    # interpretable (broad-copy vs band-confined) straight from manifest.json.
    result["manifest"]["forward_criteria_filter"] = args.forward_criteria_filter
    if args.confirmatory:
        # Provenance: the committed confirmatory_grid.py IS the pre-registration; the SHA ties this
        # run to it. pre_register_grid already set manifest["confirmatory"] + ["n_grid_full"].
        result["manifest"]["git_sha"] = _git_sha()
        result["manifest"]["confirmatory_grid_source"] = "scripts/ranker/confirmatory_grid.py"
        result["manifest"]["min_periods_used"] = args.min_periods

    # Include the true-CLV preflight in the decision payload and a dedicated file so the
    # `true_clv` exclusion is VISIBLE in operator output, never a silent all-NaN ranking.
    result["decision"]["true_clv_preflight"] = clv_preflight
    (out_dir / "true_clv_preflight.json").write_text(json.dumps(clv_preflight, indent=2))
    if clv_preflight["true_clv_excluded"]:
        print(f"true_clv EXCLUDED from the grid: {clv_preflight['reason']} "
              f"(coverage {clv_preflight['coverage_pct']}%); see true_clv_preflight.json")

    (out_dir / "manifest.json").write_text(json.dumps(result["manifest"], indent=2))
    result["return_matrix"].to_csv(out_dir / "return_matrix.csv")
    result["decision"]["leaderboard"].to_csv(out_dir / "leaderboard.csv")
    status = {k: v for k, v in result["decision"].items() if k != "leaderboard"}
    (out_dir / "decision.json").write_text(json.dumps(status, indent=2, default=str))
    # The winner's CLV diagnostic contains proxy/true t-stat and per-source coverage, or null on a
    # NO-GO — a one-file-per-diagnostic sidecar mirroring true_clv_preflight.json / mtm_coverage.json.
    (out_dir / "clv_diagnostic.json").write_text(
        json.dumps(result["decision"].get("clv_diagnostic"), indent=2, default=str))
    print(f"bake-off {result['decision']['status']}: {result['decision']['reason']}")
    bc = result["backtest_calls"]                          # realized memo reuse
    print(f"compute: {len(axes.criteria)} criteria × {result['manifest']['n_grid']} run-set configs; "
          f"{bc['distinct']} distinct backtests of {bc['total']} requested "
          f"({bc['naive_ceiling']} naive ceiling)")

    # Survivorship exposure arises when a current cache snapshot is sliced by cutoff.
    # If purges physically removed losing or inactive wallets, historical
    # as_of slices are missing them and a point-in-time roster is unreconstructable. The directional
    # bias is OPTIMISTIC (the losers a copy strategy would have followed-and-bled-on are absent). A
    # precise purge count is NOT cheaply available from the DuckDB positions view (the purge leaves no
    # in-extract ledger), so the current universe size is the cheap exposure proxy. See docs/31.
    surv = {"universe_wallets": int(ss["wallet"].nunique()),
            "universe_positions": int(len(ss)),
            "point_in_time_roster": False, "purge_hard_deletes_wallets": True,
            "directional_bias": "optimistic",
            "note": "Current-snapshot universe; #385-purged wallets are absent from historical as_of "
                    "slices. Hard-delete makes a point-in-time roster unreconstructable. See docs/31."}
    (out_dir / "survivorship.json").write_text(json.dumps(surv, indent=2))
    print(f"survivorship: universe {surv['universe_wallets']} wallets / {surv['universe_positions']} "
          f"positions (current snapshot; #385-purged wallets absent at historical as_of → optimistic "
          f"bias; survivorship.json)")

    # Marked/open measures the fraction of positions with a CLOB mark. Uncovered positions
    # contribute zero MTM. Store per-config totals and period detail for the selected trajectory.
    (out_dir / "mtm_coverage.json").write_text(json.dumps(result["mtm_coverage"], indent=2))
    wbp = result["mtm_coverage"]["winner_by_period"]
    w_open = sum(p["open_at_horizon"] for p in wbp)
    w_marked = sum(p["marked_at_horizon"] for p in wbp)
    cov_pct = f"{100.0 * w_marked / w_open:.1f}%" if w_open else "n/a"
    print(f"MTM coverage (winner): {w_marked}/{w_open} open-at-horizon positions marked "
          f"({cov_pct}); per-(config, period) detail in mtm_coverage.json")

    # The selected trajectory's resolution-lag distribution shows how slowly its still-open forward edge
    # eventually settled (advisory; quantifies the resolution-speed residual coverage alone misses).
    wco = result["mtm_coverage"]["by_config_overall"].get(result["deliverable"]["winner_key"], {})
    rl = wco.get("resolution_lag", {})
    of = wco.get("open_at_horizon_frac")
    of_str = f"{100.0 * of:.1f}%" if of is not None else "n/a"
    p50_str = f"{rl['p50_days']:.1f}d" if rl.get("p50_days") is not None else "n/a"
    p90_str = f"{rl['p90_days']:.1f}d" if rl.get("p90_days") is not None else "n/a"
    cens = rl.get("censored_frac")
    cens_str = f"{100.0 * cens:.1f}%" if cens is not None else "n/a"
    print(f"resolution lag (winner, open-at-horizon): open frac {of_str}; "
          f"median {p50_str}, p90 {p90_str}, censored {cens_str} — advisory, in mtm_coverage.json")

    # Cross-check the frozen final followed set against deployed paper realized P&L
    # (`wallet_live_stats`, which joins all-paper-fill stats with `latest_ranking`, so
    # open-only and rank-only zero-fill wallets also appear), using the baseline
    # on NO-GO. This retains incumbents missing from fresh scores. Any fetch or conversion
    # exception skips the check. After a successful fetch, zero overlap with a nonempty
    # followed set propagates as a verification failure.
    try:
        realized = fetch_paper_fills_realized_pnl()
    except Exception as exc:        # fetch and conversion failures skip this check in every run mode
        print(f"paper_fills cross-check skipped (live fetch unavailable): {exc}")
    else:
        deliverable = result["deliverable"]
        crosscheck, summary = crosscheck_deliverable(
            deliverable["follow"], deliverable["scores"], realized)
        crosscheck.to_csv(out_dir / "paper_fills_crosscheck.csv", index=False)
        print(f"paper_fills cross-check ({deliverable['winner_key']}): "
              f"{summary['live_loser_flags']} live-loser flags; overlap "
              f"{summary['overlap_count']}/{summary['n_follow']} "
              f"({100.0 * summary['overlap_fraction']:.1f}% of followed wallets)")


if __name__ == "__main__":  # pragma: no cover
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    main()
