# Working in this repository

Instructions for every coding agent. `CLAUDE.md` is a symlink to this file. What the owner says in the
current conversation comes first, then this file, then the documents.

## What this is

We research systematic trading strategies for **Kalshi (Events and Perpetuals)**, **Polymarket US**,
and **Crypto.com Exchange US** (`$3,000` Tier 0 seed scaling across AUM tiers in
`research/harness/configs/aum_tiers.json`), using local market data under `/mnt/data/market-data/local/`,
isolated evaluation stages, and offline replay. The legacy Polymarket International 15-minute wallet
copy-trading system (`strategies/copy-trade/`, `site/`, Forge ranking, and merlin monitoring) is
**intentionally switched off (owner, 2026-12-24)**.

| Part | Runs on | Code |
|---|---|---|
| Shared platform | library crates used across venues and strategies | `platform/` |
| Exchange adapters | one folder per exchange (`venues/polymarket-intl/` today; US venues graduate here via `dev-cycle`) | `venues/` |
| Offline research & replay | local development machine only: harness, firewall, campaign ledger, Day-0 recorders, and standalone Rust `pm-replay` | `research/` |
| Copy-trade ranking *(switched off)* | Forge, a small ARM computer, in a loop | `strategies/copy-trade/crates/bootstrap`, `strategies/copy-trade/ranking/rank_and_push*.sh` and the Python scripts they call |
| Copy-trade service *(switched off)* | the trading server (VPS): `pe-service` | `strategies/copy-trade/crates/service` and the crates it uses |
| Website *(switched off)* | the same server: `pe-site` | `site/` |
| Monitoring *(switched off)* | merlin, another small ARM computer | `strategies/copy-trade/monitoring/pe_watchdog.py`, `strategies/copy-trade/monitoring/missed_copy_check.py` |
| Copy-trade data *(switched off)* | Supabase Postgres | `strategies/copy-trade/db/supabase_*.sql` |

## How to work

- **Make the smallest complete change.** Write software the way DHH does: simple, concise, elegant.
  Reuse what exists. Delete what your change makes unnecessary. Ask first whether the tools and data we
  already have can do it.
- **Fix the class, not the example.** A wallet, market or error the owner names is an example of a
  problem. Solve the problem; never hard-code the example.
- **No speculative hardening.** Add a guard, fallback, retry or setting only for a failure you have proven: by
  the code itself, a reproduction or a failing test. An incident tells you what to reproduce. Remove such code
  when you meet it without that proof.
- **One plan, one worktree, one pull request, no follow-ups.** Add the side issues you meet to the plan, have
  that part reviewed too, and fix them in the same change. File a separate issue only for something big, and
  tell the owner what you filed and why.
- **Other agents work here too.** When you start, at each step, before every push and while you wait, read the
  comments on your issue and pull request, the open pull requests, and the changes in other worktrees, also
  the uncommitted ones. Where work overlaps, agree in a comment on who goes first; use issue #588 if the other
  work has none. Without an answer, the change that is further along goes first. Never overwrite, reset or
  delete work you did not make.
- **Use helpers, and check them.** Delegate searching, drafting and reviewing. Verify what comes back
  before you act on it. Helpers never change production, push or post.
- **Save wall-clock time, not care.** Run independent work and tests at the same time; if tests fail only under
  load, run fewer at once. Never skip or weaken a check to be faster.
- **Look after the machines.** Several sessions share them. Limit what a heavy job may use and watch processor,
  memory and disk while it runs. Start a long job detached, with its process id, log and exit status in files,
  and watch for its failure as well as its success. End only processes you started, by id. Give each worktree
  its own build folder on the large disk (`/mnt/data/cargo-target/<worktree>`). Delete what you created once it
  is no longer needed; look into anything else before you delete it.

## Evidence

State a fact only after you checked it. Decide what would prove you wrong and look for that first. Use the
strongest source that can answer, go further down only when it can't, and settle contradictions before you
conclude. From strongest to weakest:

1. the code, tests and settings at this commit, a database query, a test you ran now;
2. logs, live answers and process state you captured now;
3. documents here, and a vendor's official documentation, opened now;
4. memory, summaries and other websites: only when nothing above can answer, and say so.

Code shows what a commit does, not what production runs: look at the installed version for that. A test
proves only what it exercises. Fill gaps with read-only checks or short isolated experiments, and remove
them afterwards. When something can't be checked, say what you **checked**, what it **showed**, what is
**unknown** and what is **needed**.

## Talking to the owner

- Answer the question in the first line. Then add only what changes a decision.
- Use plain words and short sentences. Avoid acronyms, internal names and issue numbers.
- Give times in US Central Time. Call an estimate an estimate, and say what would make it slip.
- Report a problem the same day, including your own mistakes and what the system cannot do.
- When only the owner can decide, send a separate short message: numbered questions, lettered options,
  one marked recommendation. Meanwhile go on with everything that does not depend on the answer. Decide
  reversible technical details yourself and mention them.
- End a task with what changed, how you know it works, what is still open and why, and what is left for the
  owner, if anything.
- Never create desktop notifications.

## Production

**Copy trading is switched off (owner, 2026-12-24).** The ranking loop, the trading service, the website and the
monitoring are stopped on purpose; that is not a fault. Only the owner's explicit words start any of them again.
Until then, don't deploy to them.

Looking is always allowed if it stays light: no heavy disk reads on the trading server, nothing hungry
for memory on Forge while a ranking stage runs, no long transactions on the production database.

Deploying is part of finishing an authorized production change (owner, 2026-12-23), **only for services
that are not switched off**. After an authorized merge you may restart the affected active service once, or
install the release on Forge between two ranking cycles. Then check it live and report it.
If a new version does not come up during an authorized deployment of a previously running service, its script
may stop the trading service, or start the website's previous release again. Tell the owner at once. If that
authorized deployment left a previously running trading service stopped, bring it back without waiting for an
answer (owner, 2026-12-24): find the cause, then deploy the version that ran before or a corrected one, as the
runbook says. Never use recovery procedures to restart intentionally switched-off services.

Anything else needs the owner's explicit words for that action, every time:

- live trading: arming an account, its mode, keys, limits or orders;
- a paper P&L reset;
- stopping, killing or disabling a production program, beyond that one restart;
- changing settings or deleting data in production;
- publishing a ranking while wallets or trades are missing.

The `operate` skill has the procedures. Never print or commit secrets, credentials, private data or the live
settings, and copy them only where a runbook says so.

## Rules of the system

### Platform and architecture rules (all venues and strategies)

- Missing, stale or contradictory evidence means no trade.
- Paper and live start from the same signal and the same checks. A decision can be replayed from what was
  recorded, so record every input that affects one: its source, its own time and when we saw it, the versions of
  its format and of the code that read it, and the hash of what arrived.
- Signal math, sizing and risk checks are pure: no network, database or clock inside.
- Strategies return an `OrderIntent`. Only an execution layer, through a venue adapter, sends an order
  (today `strategies/copy-trade/crates/execution-core` implements this for copy trading). `source-*` crates
  never depend on `venue-*` crates, nor `venue-*` on a strategy.
- Respect layer boundaries (`scripts/check_layer_boundaries.py`): `platform/` never depends on `venues/` or
  `strategies/`; `venues/<venue>/` never depends on `strategies/` or another venue; strategies never depend
  on each other; nothing in production depends on `research/` or any non-workspace local path outside
  `third_party/`.

### Copy-trade rules (`strategies/copy-trade/`, switched off)

- A wallet is the unit copy trading ranks and follows. We do not infer who owns a wallet or link wallets.
- Copy trading copies a wallet's first buy in a market, never its sells, and holds until the market settles.
- The service copies exactly what the ranking measured. A rule that changes on one side (markets, price
  range, time to settlement, first buy) changes on the other in the same pull request.
- Wallets once marked as infrastructure stay excluded for good.

## Code

- Rust for everything the trading service runs, Python for ranking and operations scripts, TypeScript
  only in `site/`.
- In Rust, money, prices, probabilities, quantities and fees are `rust_decimal` or whole units, never
  floats. No narrowing `as` casts. Every channel is bounded and says what happens when it is full. No file,
  database or long computing work on an async worker.
- Tests use a fixed clock, a fixed seed and recorded inputs, never the network. A flaky test is a bug.
- Encode contracts, units, and invariants in types, names, and tests first. Keep code comments sparse
  and high-signal: document only non-obvious *why* constraints, external/broker/API quirks, subtle
  failure modes, or unencoded units/invariants—never line-by-line *what* narration or changelog prose.
  Never leave commented-out dead code, and treat updating or deleting stale comments adjacent to
  changed code as mandatory in the same diff.

## Testing and pushing

While working, run the narrowest test: `cargo nextest run -p <crate> <name>` (or
`cargo test --locked --manifest-path research/engine/Cargo.toml` for the standalone replay engine). Before
**every** push, on the exact commit you push, this must exit 0 using the Python environment that `README.md`
sets up:

```bash
.venv-analysis/bin/python scripts/run_ci_suites.py local
```

(Or activate `.venv-analysis` and run `python3 scripts/run_ci_suites.py local`.) It picks the checks your
change can affect, as GitHub does for the pull request, and it has no exceptions. New checks belong in that
script and run beside the others. Branch as `feat/<short-name>` from a fresh `origin/main` in its own
worktree; never work in the main checkout. Never merge while a check is red or still running.

## Skills

If the owner names one of these, or the request fits one, read its `SKILL.md` completely and follow it.

| Skill | Use it to |
|---|---|
| [`feature-dev`](.agents/skills/feature-dev/SKILL.md) | turn a request into a reviewed, evidence-backed plan in a GitHub issue |
| [`plan-review`](.agents/skills/plan-review/SKILL.md) | judge and improve an unbuilt plan with anti-churn convergence rules |
| [`dev-cycle`](.agents/skills/dev-cycle/SKILL.md) | take an approved change through code, adversarial review, CI, merge and deployment |
| [`deep-review`](.agents/skills/deep-review/SKILL.md) | run a multi-lens, multi-round adversarial panel review on major architecture or money changes |
| [`research-harness`](.agents/skills/research-harness/SKILL.md) | operate `research/harness/` and `research/engine/` safely under the 3-way split firewall |
| [`market-data-hub`](.agents/skills/market-data-hub/SKILL.md) | stage, query, compact and clean up datasets from `/mnt/data/market-data/local/` safely |
| [`strategy-research`](.agents/skills/strategy-research/SKILL.md) | discover Stage-1 `dev_train` alpha and cryptographically lock passing strategy packs |
| [`strategy-portfolio`](.agents/skills/strategy-portfolio/SKILL.md) | lead-only private unseen exam, zero-shared-code audit, portfolio admission, holdout veto and Rust graduation |
| [`continuous-research`](.agents/skills/continuous-research/SKILL.md) | run the 10+1 autonomous research and execution-forensics loop under AUM-tier locks |
| [`operate`](.agents/skills/operate/SKILL.md) | check, deploy, restart or repair anything in production |

They live in `.agents/skills`. `.claude/skills` holds links to them, made by
`bash scripts/check_skill_parity.sh --sync`. Keep them free of any one tool's names.

## Documents

| Read | When you touch |
|---|---|
| `docs/architecture.md` | anything you don't know yet: programs, hosts, crates, data flow |
| `strategies/copy-trade/docs/strategy.md` | whom we follow, what we copy, size, risk, live mode |
| `docs/sources.md` | any outside service |
| `strategies/copy-trade/docs/ranking-runbook.md` | the ranking loop on Forge |
| `strategies/copy-trade/docs/service-runbook.md` | `pe-service` in production: deploy, reset, recover |
| `strategies/copy-trade/docs/canary-runbook.md` | the separate live test program |
| `docs/glossary.md` | a word you don't recognize |
| `site/README.md` | the website |
| `research/README.md` | offline US multi-venue strategy research, harness, recorders and replay |

A document says what the repository does now. It holds no plans and no history, and it changes in the
same pull request as the code. A default lives in the code with its reason beside it; documents name it
instead of copying it. Only `strategies/copy-trade/docs/strategy.md` also states the numbers of the strategy, each with the name of its setting.
