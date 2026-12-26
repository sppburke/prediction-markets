# Research

Workspace for exploratory research, offline backtesting, and strategy design for **Kalshi (Events +
Perpetuals)**, **Polymarket US**, and **Crypto.com Exchange US**.

- **Master plan:** [research/ROADMAP_AND_EXECUTION_PLAN.md](ROADMAP_AND_EXECUTION_PLAN.md).
- **Shared design-slice memory & Alpha Anatomy:** [research/memory/RESEARCH_PRIORS.md](memory/RESEARCH_PRIORS.md)
  (pinned `How Our Live Alpha Works`, untested low-parameter hypotheses, closed dead-ends, and distilled
  round lessons — strictly `dev_train <= 2026-11-30`) and [research/memory/ALPHA_ANATOMY.md](memory/ALPHA_ANATOMY.md).
- **Research harness:** [research/harness/README.md](harness/README.md) and
  [research/harness/PLAYBOOK.md](harness/PLAYBOOK.md) (pure-Python governance, positive-allowlist
  `sandbox.sh` isolation, stage-isolated `preflight_manifest.json` checker, deterministic FIFO L2
  maker/cancel-race replay, exact `Decimal` venue fee/payoff math, UCB1/Thompson adaptive frontier
  ledger, outcome-blind 7-key `execution_physics.v1` telemetry compiler, and portfolio correlation/Kelly
  optimizer), paired with the standalone zero-dependency compiled Rust binary-book replay and fee
  helper in [research/engine/](engine/).
- **Day-0 recorders & weather archive:** [research/recorders/parquet_sink.py](recorders/parquet_sink.py),
  `kalshi_ws.py`, `cryptocom_spot_ws.py`, §19-gated `polymarket_us_ws.py`, and `weather_archive.py`
  (ZSTD Parquet capture into `/mnt/data/market-data/local/` under `DEFAULT_MIN_FREE_GIB` /
  `DEFAULT_MIN_MEM_GIB` in `parquet_sink.py`).
- **Strategy packs:** Copy [research/packs/_template/](packs/_template/) to `research/packs/<pack>/`
  and follow `.agents/skills/strategy-research/SKILL.md`.
- **Shared local market-data hub:** Follow `.agents/skills/market-data-hub/SKILL.md` to stage zero-copy
  `dev_train` / `private_exam` / `sealed_holdout` batch views (`local/batches/`), query daily compacted
  Parquets (`local/clean/`), and compile `.pmticks` from `/mnt/data/market-data/local/` under the hub's
  disk guard (and `PM_HARNESS_MIN_DISK_GIB` / `PM_HARNESS_MIN_MEM_GIB` inside `sandbox.sh`). Large raw
  datasets stay outside git in `/mnt/data/market-data/local/` and git-ignored `data/`.
- Nothing in production (`platform/`, `venues/`, `strategies/`) may depend on `research/`
  (`scripts/check_layer_boundaries.py`).
- Once a strategy clears the complete `.agents/skills/strategy-portfolio/SKILL.md` governance chain
  (Stage-1 `dev_train` lock, lead-only `private_exam` on an adequate unseen sample, independent
  zero-shared-code reproduction, portfolio admission, and single-use `sealed_holdout` veto unlocked by
  explicit written owner approval and lead receipt), graduate its production code into `strategies/` and
  its venue adapter into `venues/` via `.agents/skills/dev-cycle/SKILL.md`.
