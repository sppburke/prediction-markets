"""Pure-Python deterministic statistical governance, calibration, bootstrap, and portfolio math."""
from __future__ import annotations

import math
import random
from typing import Sequence


def _check_finite_seq(xs: Sequence[float], name: str = "values") -> list[float]:
    out = [float(x) for x in xs]
    if not out:
        raise ValueError(f"{name} must be non-empty")
    if any(not math.isfinite(x) for x in out):
        raise ValueError(f"{name} contains non-finite values")
    return out


def brier_score(probs: Sequence[float], outcomes: Sequence[int]) -> float:
    ps = _check_finite_seq(probs, "probs")
    ys = [int(y) for y in outcomes]
    if len(ps) != len(ys):
        raise ValueError("probs and outcomes length mismatch")
    if any(p < 0.0 or p > 1.0 for p in ps):
        raise ValueError("probs must lie in [0, 1]")
    if any(y not in (0, 1) for y in ys):
        raise ValueError("outcomes must be 0 or 1")
    return sum((p - y) ** 2 for p, y in zip(ps, ys)) / len(ps)


def log_loss(probs: Sequence[float], outcomes: Sequence[int], *, eps: float = 1e-12) -> float:
    ps = _check_finite_seq(probs, "probs")
    ys = [int(y) for y in outcomes]
    if len(ps) != len(ys):
        raise ValueError("probs and outcomes length mismatch")
    tot = 0.0
    for p, y in zip(ps, ys):
        q = min(1.0 - eps, max(eps, p))
        tot += -(y * math.log(q) + (1 - y) * math.log(1.0 - q))
    return tot / len(ps)


def expected_calibration_error(probs: Sequence[float], outcomes: Sequence[int], *, bins: int = 10) -> float:
    ps = _check_finite_seq(probs, "probs")
    ys = [int(y) for y in outcomes]
    if len(ps) != len(ys) or bins < 1:
        raise ValueError("Invalid inputs for ECE")
    n = len(ps)
    ece = 0.0
    for b in range(bins):
        lo = b / bins
        hi = (b + 1) / bins
        idxs = [i for i, p in enumerate(ps) if (lo <= p <= hi if b == bins - 1 else lo <= p < hi)]
        if not idxs:
            continue
        mean_p = sum(ps[i] for i in idxs) / len(idxs)
        mean_y = sum(ys[i] for i in idxs) / len(idxs)
        ece += (len(idxs) / n) * abs(mean_p - mean_y)
    return ece


def required_bootstrap_replicates(study_index_s: int, *, min_b: int = 1000) -> int:
    """Ensure bootstrap resolution can clear alpha_s = 0.10 / (s * (s + 1))."""
    if study_index_s < 1:
        raise ValueError("study_index_s must be >= 1")
    return max(min_b, 10 * study_index_s * (study_index_s + 1))


def alpha_spending_threshold(study_index_s: int, *, base_alpha: float = 0.10) -> float:
    if study_index_s < 1:
        raise ValueError("study_index_s must be >= 1")
    return base_alpha / (study_index_s * (study_index_s + 1))


def circular_block_bootstrap_means(
    series: Sequence[float],
    *,
    block_len: int,
    replicates: int = 1000,
    seed: int = 0,
) -> list[float]:
    """Deterministic circular block bootstrap means for serially correlated daily PnL."""
    xs = _check_finite_seq(series, "series")
    n = len(xs)
    if not 1 <= block_len <= n:
        raise ValueError(f"block_len must lie in [1, {n}], got {block_len}")
    if replicates < 1:
        raise ValueError("replicates must be >= 1")
    rng = random.Random(seed)
    n_blocks = (n + block_len - 1) // block_len
    means: list[float] = []
    for _ in range(replicates):
        total = 0.0
        taken = 0
        for _ in range(n_blocks):
            start = rng.randrange(n)
            for offset in range(block_len):
                if taken >= n:
                    break
                total += xs[(start + offset) % n]
                taken += 1
        means.append(total / n)
    return means


def romano_wolf_maxt_pvalues(
    arm_series: Sequence[Sequence[float]],
    *,
    block_len: int,
    replicates: int = 1000,
    seed: int = 0,
) -> list[float]:
    """Single-step shared-draw circular-block maxT FWER p-values (one-sided, H0: mean <= 0; conservative bound to step-down Romano-Wolf)."""
    if not arm_series:
        raise ValueError("arm_series must be non-empty")
    arms = [_check_finite_seq(s, f"arm[{i}]") for i, s in enumerate(arm_series)]
    n = len(arms[0])
    if any(len(a) != n for a in arms):
        raise ValueError("All arms must have identical session length")
    if not 1 <= block_len <= n:
        raise ValueError(f"block_len must lie in [1, {n}]")

    obs_means = [sum(a) / n for a in arms]
    obs_stds = [
        math.sqrt(sum((x - m) ** 2 for x in a) / max(n - 1, 1))
        for a, m in zip(arms, obs_means)
    ]
    obs_t = [
        (m / (sd / math.sqrt(n))) if sd > 0 else (math.inf if m > 0 else 0.0)
        for m, sd in zip(obs_means, obs_stds)
    ]
    centered = [[x - m for x in a] for a, m in zip(arms, obs_means)]

    rng = random.Random(seed)
    n_blocks = (n + block_len - 1) // block_len
    exceed = [0] * len(arms)

    for _ in range(replicates):
        idxs: list[int] = []
        for _ in range(n_blocks):
            st = rng.randrange(n)
            for off in range(block_len):
                if len(idxs) >= n:
                    break
                idxs.append((st + off) % n)
        max_null_t = -math.inf
        for a_idx, c_arm in enumerate(centered):
            bm = sum(c_arm[i] for i in idxs) / n
            bvar = sum((c_arm[i] - bm) ** 2 for i in idxs) / max(n - 1, 1)
            bsd = math.sqrt(bvar)
            bt = (bm / (bsd / math.sqrt(n))) if bsd > 0 else 0.0
            if bt > max_null_t:
                max_null_t = bt
        for a_idx, t_val in enumerate(obs_t):
            if max_null_t >= t_val:
                exceed[a_idx] += 1

    return [(e + 1) / (replicates + 1) for e in exceed]


def benjamini_hochberg(p_values: Sequence[float], *, q: float = 0.05) -> list[dict[str, float | int | bool]]:
    """Step-up Benjamini-Hochberg false-discovery control across registered entries."""
    if not (0.0 < q <= 1.0):
        raise ValueError("q must lie in (0, 1]")
    ps = _check_finite_seq(p_values, "p_values")
    if any(p < 0.0 or p > 1.0 for p in ps):
        raise ValueError("p_values must lie in [0, 1]")
    m = len(ps)
    order = sorted(range(m), key=lambda i: (ps[i], i))
    k_max = 0
    for rank, idx in enumerate(order, start=1):
        if ps[idx] <= q * rank / m:
            k_max = rank
    # Compute step-up adjusted q-values monotonically from the largest rank downward.
    q_adj = [1.0] * m
    running_min = 1.0
    for rank in range(m, 0, -1):
        idx = order[rank - 1]
        running_min = min(running_min, min(1.0, ps[idx] * m / rank))
        q_adj[idx] = running_min
    out: list[dict[str, float | int | bool]] = [{} for _ in range(m)]
    for rank, idx in enumerate(order, start=1):
        out[idx] = {
            "index": idx,
            "p_value": ps[idx],
            "rank": rank,
            "threshold": q * rank / m,
            "q_adjusted": q_adj[idx],
            "passed": rank <= k_max,
        }
    return out


def pearson_corr(xs: Sequence[float], ys: Sequence[float]) -> float:
    ax = _check_finite_seq(xs, "xs")
    ay = _check_finite_seq(ys, "ys")
    if len(ax) != len(ay) or len(ax) < 2:
        raise ValueError("Need at least 2 aligned finite observations for correlation")
    mx = sum(ax) / len(ax)
    my = sum(ay) / len(ay)
    num = sum((x - mx) * (y - my) for x, y in zip(ax, ay))
    dx = math.sqrt(sum((x - mx) ** 2 for x in ax))
    dy = math.sqrt(sum((y - my) ** 2 for y in ay))
    if dx == 0.0 or dy == 0.0:
        return 0.0
    return max(-1.0, min(1.0, num / (dx * dy)))


def check_per_book_independence(
    candidate_daily: Sequence[float],
    incumbents_daily: dict[str, Sequence[float]],
    *,
    max_abs_corr: float = 0.35,
) -> tuple[bool, dict[str, float]]:
    """Enforce |rho| <= max_abs_corr against EVERY retained incumbent separately (never pooled)."""
    corrs: dict[str, float] = {}
    ok = True
    for name, inc in incumbents_daily.items():
        r = pearson_corr(candidate_daily, inc)
        corrs[name] = r
        if abs(r) > max_abs_corr:
            ok = False
    return ok, corrs


def effective_independent_bets(corr_matrix: Sequence[Sequence[float]]) -> float:
    """Participation-ratio proxy N_eff = N^2 / sum_{i,j} corr_{i,j}^2 (equals (sum lam)^2 / sum lam^2)."""
    n = len(corr_matrix)
    if n == 0:
        return 0.0
    sq_sum = 0.0
    for row in corr_matrix:
        if len(row) != n:
            raise ValueError("Correlation matrix must be square")
        for val in row:
            if not math.isfinite(val):
                raise ValueError("Correlation matrix contains non-finite value")
            sq_sum += val * val
    return (n * n) / sq_sum if sq_sum > 0 else 0.0


def quarter_kelly_binary_fraction(
    true_prob: float,
    market_price: float,
    *,
    fee_per_contract: float = 0.0,
    kelly_scale: float = 0.25,
) -> float:
    """Fractional Kelly stake fraction for buying YES at market_price + fee (payout $1)."""
    if not (0.0 < true_prob < 1.0):
        raise ValueError("true_prob must lie in (0, 1)")
    eff_cost = market_price + fee_per_contract
    if not (0.0 < eff_cost < 1.0):
        return 0.0
    edge = true_prob - eff_cost
    if edge <= 0.0:
        return 0.0
    # Binary buy YES at c: win (1 - c) with prob p, lose c with prob (1 - p) -> f* = (p - c) / (1 - c).
    full_kelly = edge / (1.0 - eff_cost)
    return max(0.0, kelly_scale * full_kelly)
