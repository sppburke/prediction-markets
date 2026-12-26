"""Pure-Python deterministic statistical governance, calibration, bootstrap, shrinkage, and portfolio math."""
from __future__ import annotations

import math
import random
from typing import Any, Sequence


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


def validate_block_length(n_obs: int, block_len: int) -> None:
    """Reject degenerate circular-bootstrap block lengths (fixes the 22-day / 21-block counterexample).

    When block_len > n_obs // 2 (for n_obs >= 2), every circular resample shares almost the entire
    sample and collapses the null t-distribution, creating severe false positives under a fair-coin null.
    """
    if n_obs < 2:
        raise ValueError(f"Bootstrap requires at least 2 observations, got {n_obs}")
    max_safe = max(1, n_obs // 2)
    if not (1 <= block_len <= max_safe):
        raise ValueError(
            f"Degenerate block_len={block_len} for n_obs={n_obs} (must lie in [1, {max_safe}]; "
            "use adaptive_block_lengths(n_obs) on short windows)"
        )


def adaptive_block_lengths(n_obs: int, requested: Sequence[int] = (5, 21)) -> list[int]:
    """Return valid non-degenerate block lengths for a sample of length n_obs (e.g. 17-day private_exam)."""
    if n_obs < 4:
        raise ValueError(f"Insufficient sample length n_obs={n_obs} for block bootstrap (need >= 4)")
    max_safe = max(1, n_obs // 2)
    valid = sorted({b for b in requested if 1 <= b <= max_safe})
    if valid:
        return valid
    return sorted({max(1, n_obs // 6), max(2, n_obs // 3)})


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
    validate_block_length(n, block_len)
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


def _circular_block_joint_core(
    arm_series: Sequence[Sequence[float]],
    *,
    block_len: int,
    replicates: int = 1000,
    seed: int = 0,
    check_per_arm_collapse: bool = False,
) -> dict[str, Any]:
    """Shared exact ordered per-draw circular-block bootstrap core (one-sided, H0: mean <= 0).

    Retains exact ordered float arithmetic per draw while constructing each arm's contiguous
    circular block draw via doubled-array slices and accumulating marginal and joint exceedances
    in one pass.
    """
    if not arm_series:
        raise ValueError("arm_series must be non-empty")
    if isinstance(replicates, bool) or not isinstance(replicates, int) or replicates < 1:
        raise ValueError(f"replicates must be an integer >= 1, got {replicates!r}")
    arms = [_check_finite_seq(s, f"arm[{i}]") for i, s in enumerate(arm_series)]
    n = len(arms[0])
    if any(len(a) != n for a in arms):
        raise ValueError("All arms must have identical session length")
    validate_block_length(n, block_len)

    k = len(arms)
    denom_nm1 = max(n - 1, 1)
    sqrt_n = math.sqrt(n)
    obs_means = [sum(a) / n for a in arms]
    obs_t: list[float] = []
    for idx_a, (a, m) in enumerate(zip(arms, obs_means)):
        if min(a) == max(a):
            raise ValueError(f"arm[{idx_a}] has zero variance (constant series); t-statistic is undefined")
        sd = math.sqrt(sum((x - m) ** 2 for x in a) / denom_nm1)
        if sd == 0.0:
            raise ValueError(f"arm[{idx_a}] has zero variance; t-statistic is undefined")
        obs_t.append(m / (sd / sqrt_n))

    centered = [[x - m for x in a] for a, m in zip(arms, obs_means)]
    doubled = [c + c for c in centered]

    rng = random.Random(seed)
    n_blocks = (n + block_len - 1) // block_len
    full_nb = n_blocks - 1
    tail_len = n - full_nb * block_len

    exceed_raw = [0] * k
    exceed_max = [0] * k
    all_degenerate_draws = 0
    min_null_max_t = math.inf
    max_null_max_t = -math.inf

    arm_degenerate = [0] * k
    arm_min_t = [math.inf] * k
    arm_max_t = [-math.inf] * k

    for _ in range(replicates):
        starts = [rng.randrange(n) for _ in range(n_blocks)]
        last_st = starts[-1]
        max_null_t = -math.inf
        any_non_degenerate = False
        for j in range(k):
            d_arm = doubled[j]
            vals: list[float] = []
            ext = vals.extend
            for bi in range(full_nb):
                st = starts[bi]
                ext(d_arm[st : st + block_len])
            ext(d_arm[last_st : last_st + tail_len])

            bm = sum(vals) / n
            if min(vals) == max(vals):
                # Consistent sign limit for zero-variance centered bootstrap resample:
                # positive constant centered sample yields +inf (never 0.0!), negative yields -inf.
                bt = math.inf if bm > 0.0 else (-math.inf if bm < 0.0 else 0.0)
                arm_degenerate[j] += 1
            else:
                bvar = sum((v - bm) ** 2 for v in vals) / denom_nm1
                bsd = math.sqrt(bvar)
                if bsd == 0.0:
                    bt = math.inf if bm > 0.0 else (-math.inf if bm < 0.0 else 0.0)
                    arm_degenerate[j] += 1
                else:
                    any_non_degenerate = True
                    bt = bm / (bsd / sqrt_n)

            if bt < arm_min_t[j]:
                arm_min_t[j] = bt
            if bt > arm_max_t[j]:
                arm_max_t[j] = bt
            if bt >= obs_t[j]:
                exceed_raw[j] += 1
            if bt > max_null_t:
                max_null_t = bt

        if not any_non_degenerate:
            all_degenerate_draws += 1
        if max_null_t < min_null_max_t:
            min_null_max_t = max_null_t
        if max_null_t > max_null_max_t:
            max_null_max_t = max_null_t
        for a_idx, t_val in enumerate(obs_t):
            if max_null_t >= t_val:
                exceed_max[a_idx] += 1

    if all_degenerate_draws == replicates or (replicates >= 2 and abs(max_null_max_t - min_null_max_t) <= 1e-12):
        raise ValueError("Collapsed zero-variance null bootstrap distribution across replicates")

    if check_per_arm_collapse:
        for j in range(k):
            if arm_degenerate[j] == replicates or (
                replicates >= 2 and (arm_max_t[j] == arm_min_t[j] or abs(arm_max_t[j] - arm_min_t[j]) <= 1e-12)
            ):
                raise ValueError(f"Collapsed zero-variance marginal null bootstrap distribution on arm[{j}]")

    denom = replicates + 1
    return {
        "obs_means": obs_means,
        "obs_t": obs_t,
        "raw_p": [(e + 1) / denom for e in exceed_raw],
        "maxt_p": [(e + 1) / denom for e in exceed_max],
        "block_len": block_len,
        "replicates": replicates,
        "n_obs": n,
        "k_arms": k,
    }


def romano_wolf_maxt_pvalues(
    arm_series: Sequence[Sequence[float]],
    *,
    block_len: int,
    replicates: int = 1000,
    seed: int = 0,
) -> list[float]:
    """Single-step shared-draw circular-block maxT FWER p-values (one-sided, H0: mean <= 0)."""
    core = _circular_block_joint_core(
        arm_series,
        block_len=block_len,
        replicates=replicates,
        seed=seed,
        check_per_arm_collapse=False,
    )
    return list(core["maxt_p"])


def circular_block_joint_inference(
    arm_series: Sequence[Sequence[float]],
    *,
    block_len: int,
    replicates: int = 1000,
    seed: int = 0,
    q: float = 0.05,
    study_index_s: int | None = None,
) -> dict[str, Any]:
    """Shared-draw circular-block studentized-mean inference returning raw p, BH q, and Romano-Wolf maxT."""
    if study_index_s is not None:
        if isinstance(study_index_s, bool) or not isinstance(study_index_s, int) or study_index_s < 1:
            raise ValueError(f"study_index_s must be an integer >= 1, got {study_index_s!r}")
        req_b = required_bootstrap_replicates(study_index_s)
        if isinstance(replicates, bool) or not isinstance(replicates, int) or replicates < req_b:
            raise ValueError(
                f"replicates={replicates} is under-powered for study_index_s={study_index_s} "
                f"(requires >= {req_b} via required_bootstrap_replicates)"
            )
    core = _circular_block_joint_core(
        arm_series,
        block_len=block_len,
        replicates=replicates,
        seed=seed,
        check_per_arm_collapse=True,
    )
    bh_rows = benjamini_hochberg(core["raw_p"], q=q)
    out: dict[str, Any] = {
        "obs_means": core["obs_means"],
        "obs_t": core["obs_t"],
        "raw_p": core["raw_p"],
        "bh_q": [float(r["q_adjusted"]) for r in bh_rows],
        "bh_passed": [bool(r["passed"]) for r in bh_rows],
        "maxt_p": core["maxt_p"],
        "block_len": core["block_len"],
        "replicates": core["replicates"],
        "n_obs": core["n_obs"],
        "k_arms": core["k_arms"],
    }
    if study_index_s is not None:
        thr = alpha_spending_threshold(study_index_s)
        out["study_index_s"] = study_index_s
        out["alpha_spending_threshold"] = thr
        out["passes_alpha_spending"] = [p <= thr for p in out["maxt_p"]]
    return out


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


def event_effective_sample_size(cluster_exposures: Sequence[float]) -> float:
    """Concentration-adjusted independent-cluster count N_cluster = (sum |a_c|)^2 / sum a_c^2."""
    xs = _check_finite_seq(cluster_exposures, "cluster_exposures")
    abs_sum = sum(abs(x) for x in xs)
    sq_sum = sum(x * x for x in xs)
    if sq_sum <= 0.0:
        return 0.0
    return (abs_sum * abs_sum) / sq_sum


def _norm_ppf_approx(p: float) -> float:
    """Rational approximation to standard normal quantile for power calculations (0.5 <= p < 1)."""
    if not (0.5 <= p < 1.0):
        raise ValueError(f"p must lie in [0.5, 1), got {p}")
    if p == 0.5:
        return 0.0
    # Acklam's minimax approximation (max error < 1.15e-9)
    a = (-3.969683028665376e01, 2.209460984245205e02, -2.759285104469687e02,
         1.383577518672690e02, -3.066479806614716e01, 2.506628277459239e00)
    b = (-5.447609879822406e01, 1.615858368580409e02, -1.556989798598866e02,
         6.680131188771972e01, -1.328068155288572e01)
    c = (-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e00,
         -2.549732539343734e00, 4.374664141464968e00, 2.938163982698783e00)
    d = (7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e00, 3.754408661907416e00)
    if p <= 0.97575:
        q = p - 0.5
        r = q * q
        return (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q / (
            ((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r + 1.0
        )
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5]) / (
        (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
    )


def required_effective_sample_size(
    min_economic_edge: float,
    outcome_sd: float,
    *,
    alpha: float = 0.05,
    power: float = 0.80,
) -> float:
    """Planning approximation N_min = ((z_{1-alpha} + z_power) * sigma / delta_*)^2 for one-sided test."""
    if min_economic_edge <= 0.0 or outcome_sd <= 0.0:
        raise ValueError("min_economic_edge and outcome_sd must be strictly positive")
    if not (0.0 < alpha < 0.5) or not (0.5 <= power < 1.0):
        raise ValueError("alpha must lie in (0, 0.5) and power in [0.5, 1)")
    z_a = _norm_ppf_approx(1.0 - alpha)
    z_p = _norm_ppf_approx(power)
    return ((z_a + z_p) * outcome_sd / min_economic_edge) ** 2


def shrink_edge_empirical_bayes(
    observed_edge: float,
    standard_error: float,
    *,
    prior_mean: float = 0.0,
    prior_sd: float,
    z_lower: float = 1.6448536269514722,
) -> dict[str, float]:
    """Normal-normal shrinkage conditional on supplied prior parameters (mu_0, tau_0).

    Callers estimating (prior_mean, prior_sd) empirically across a family should fit them strictly
    on dev_train history before locking. All inputs must be finite.
    """
    for name, val in (
        ("observed_edge", observed_edge),
        ("standard_error", standard_error),
        ("prior_mean", prior_mean),
        ("prior_sd", prior_sd),
        ("z_lower", z_lower),
    ):
        if not math.isfinite(float(val)):
            raise ValueError(f"{name} must be finite, got {val!r}")
    if standard_error <= 0.0 or prior_sd < 0.0 or z_lower < 0.0:
        raise ValueError("standard_error must be > 0, prior_sd >= 0, and z_lower >= 0")
    s2 = standard_error * standard_error
    t2 = prior_sd * prior_sd
    weight = t2 / (t2 + s2) if (t2 + s2) > 0.0 else 0.0
    post_mean = prior_mean + weight * (observed_edge - prior_mean)
    post_sd = math.sqrt((t2 * s2) / (t2 + s2)) if t2 > 0.0 else 0.0
    return {
        "shrinkage_weight": weight,
        "posterior_mean": post_mean,
        "posterior_sd": post_sd,
        "conservative_lower_bound": post_mean - z_lower * post_sd,
    }


def pearson_corr_checked(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """Pearson correlation returning None (undefined) when either series is constant / zero-variance."""
    ax = _check_finite_seq(xs, "xs")
    ay = _check_finite_seq(ys, "ys")
    if len(ax) != len(ay) or len(ax) < 2:
        raise ValueError("Need at least 2 aligned finite observations for correlation")
    # Detect constant input directly BEFORE float centering (avoids tiny float-mean residual drift on e.g. [0.11]*10).
    if min(ax) == max(ax) or min(ay) == max(ay):
        return None
    mx = sum(ax) / len(ax)
    my = sum(ay) / len(ay)
    num = sum((x - mx) * (y - my) for x, y in zip(ax, ay))
    dx = math.sqrt(sum((x - mx) ** 2 for x in ax))
    dy = math.sqrt(sum((y - my) ** 2 for y in ay))
    if dx == 0.0 or dy == 0.0:
        return None
    return max(-1.0, min(1.0, num / (dx * dy)))


def pearson_corr(xs: Sequence[float], ys: Sequence[float]) -> float:
    r = pearson_corr_checked(xs, ys)
    return 0.0 if r is None else r


def check_per_book_independence(
    candidate_daily: Sequence[float],
    incumbents_daily: dict[str, Sequence[float]],
    *,
    max_abs_corr: float = 0.35,
) -> tuple[bool, dict[str, float | None]]:
    """Enforce |rho| <= max_abs_corr against EVERY retained incumbent separately (fails closed on undefined)."""
    corrs: dict[str, float | None] = {}
    ok = True
    for name, inc in incumbents_daily.items():
        r = pearson_corr_checked(candidate_daily, inc)
        corrs[name] = r
        if r is None or abs(r) > max_abs_corr:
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
    for name, val in (
        ("true_prob", true_prob),
        ("market_price", market_price),
        ("fee_per_contract", fee_per_contract),
        ("kelly_scale", kelly_scale),
    ):
        if not math.isfinite(float(val)):
            raise ValueError(f"{name} must be finite")
    if not (0.0 < true_prob < 1.0):
        raise ValueError("true_prob must lie in (0, 1)")
    if kelly_scale <= 0.0 or fee_per_contract < 0.0:
        raise ValueError("kelly_scale must be > 0 and fee_per_contract >= 0")
    eff_cost = market_price + fee_per_contract
    if not (0.0 < eff_cost < 1.0):
        return 0.0
    edge = true_prob - eff_cost
    if edge <= 0.0:
        return 0.0
    full_kelly = edge / (1.0 - eff_cost)
    return max(0.0, kelly_scale * full_kelly)


def validate_binary_simplex_allocation(
    weights: Sequence[float] | dict[str, float],
    *,
    max_total: float = 1.0,
    tol: float = 1e-12,
) -> tuple[bool, float]:
    """Validate 100%-collateralized binary simplex constraint: all w_i >= 0 and sum(w_i) <= max_total."""
    if not math.isfinite(float(max_total)) or max_total <= 0.0:
        raise ValueError("max_total must be finite and > 0")
    vals = list(weights.values()) if isinstance(weights, dict) else list(weights)
    clean: list[float] = []
    for w in vals:
        fw = float(w)
        if not math.isfinite(fw):
            raise ValueError(f"Non-finite allocation weight: {w!r}")
        if fw < 0.0:
            return False, sum(clean) + fw
        clean.append(fw)
    total = sum(clean)
    return (total <= max_total + tol), total


def allocate_quarter_kelly_simplex(
    opportunities: Sequence[dict[str, float]],
    *,
    kelly_scale: float = 0.25,
    max_total: float = 1.0,
) -> list[float]:
    """Allocate fractional-Kelly weights across simultaneous binary positions respecting sum(w_i) <= max_total."""
    if not math.isfinite(float(max_total)) or max_total <= 0.0:
        raise ValueError("max_total must be finite and > 0")
    raw = [
        quarter_kelly_binary_fraction(
            float(op["true_prob"]),
            float(op["market_price"]),
            fee_per_contract=float(op.get("fee_per_contract", 0.0)),
            kelly_scale=kelly_scale,
        )
        for op in opportunities
    ]
    total = sum(raw)
    if total <= max_total or total <= 0.0:
        return raw
    scale = max_total / total
    return [w * scale for w in raw]
