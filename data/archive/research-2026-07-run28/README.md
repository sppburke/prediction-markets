# run28 — 2026 weekly full-grid bake-off (archived artifacts)

The referenced documents are stored at commit `522f1f0`; read them with `git show 522f1f0:docs/<name>`.

Findings document: `docs/33-RUN28-2026-WEEKLY-BAKEOFF-RESULTS.md`. Evidence class:
**bench-composition / descriptive only** per `docs/32` §1 (amendment A4) — never certification.

Provenance: repository commit `a1d7601`; input cache integrity checksum recorded in `box_cache.sha`.

| file | what it is |
|---|---|
| `decision.json` | harness verdict: WINNER, PBO 0.0103, Hansen-SPA p=0.005, CPR go, 24/24 clean periods; AKM/MRSW/FCR uncertainty block |
| `leaderboard.csv` | 768 configs × per-config moments (cum_return, weekly mean/sd/sr/se, CLV diagnostics) |
| `return_matrix.csv` | 24 weekly USD P&L rows × 768 config columns (the frozen panel; column sums == leaderboard cum_return to 3e-11) |
| `capacity_leaderboard.csv` | derived: capacity-feasible $/week ranking at the live bankroll (see `docs/33` §4 for the metric) |
| `mtm_coverage.json` | per-config `positions_in_window`, open-at-horizon, MTM mark rates, resolution-lag stats |
| `manifest.json` | pre-registered grid: axes + all 768 config keys, created_at, forward_criteria_filter=true |
| `survivorship.json` | standing optimistic-bias disclosure (#385 purge; current-snapshot universe) |
| `true_clv_preflight.json` | true_clv exclusion record: coverage 25% < 30% gate (#429 permanent ceiling) |
| `clv_diagnostic.json` | advisory CLV t-stats (excluded from primary conclusions per `docs/32` A3) |
| `progress.jsonl` | phase timings: materialize 227s, screen 692s, grid 34,165s (9.49 h) |
| `analysis_capacity.py` | capacity + TTR + policy analysis that generates `capacity_leaderboard.csv` from sibling CSVs |
| `verify_ttr_pairing.py` | independent adversarial verification of the TTR pairing (structural parse, no shared code) |
| `launch_run28.sh` / `run28.log` | launcher CLI and run log of the authoritative run |
| `launch_run28b.sh` / `run28b.log` | archived alternate-runner log (not used for `decision.json`) |
| `bootstrap.sh` / `bootstrap.log` | host setup script and log |
| `box_cache.sha` | sha256 of the input `wallet_cache.db` slice |
| `build-pe-bootstrap.log` | release build log |

Reproduce the analysis from inside this directory (requires `pandas` and `numpy` from the root
`.venv-analysis` environment; warns that running in place overwrites tracked `capacity_leaderboard.csv`,
so run on a disposable copy of this directory):

```bash
../../../.venv-analysis/bin/python analysis_capacity.py
```

NW t-stats independently match `statsmodels` OLS-HAC (`maxlags=2, use_correction=False`) to `1e-15`.
