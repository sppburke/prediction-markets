---
name: dev-cycle
description: >-
  Use when asked to build, fix, ship or "dev cycle" a specific change in this repository, through
  verified merge to hosted main and deployment where applicable. Not when the request ends at a plan,
  a standalone review, a diagnosis, offline strategy research, or a local-only edit.
---

# Dev cycle

Take one agreed change from its reviewed plan to green hosted `main` (and verified deployment where
applicable) in one isolated sibling worktree and one pull request. Read
[references/commands.md](references/commands.md) before the first push. `AGENTS.md` applies without
restatement.

Keep a durable scratch task list outside the repository and update it at every boundary so work resumes
cleanly after any interruption.

## 1. Bind state, scan peers and verify the plan gate

1. Fetch `origin/main` and inspect the primary checkout, `HEAD`, `origin/main`, open pull requests,
   `feat/*` branches and all worktrees (including uncommitted diffs). Read the driving issue and every
   comment.
2. If another open PR or worktree touches the same files or shared contracts, coordinate order in a plain
   comment on both sides (or issue `#588` if none exists) before editing.
3. **Already-satisfied short-circuit:** If freshly fetched `origin/main` already satisfies every acceptance
   criterion with primary evidence, record proof on the issue and stop without creating a branch.
4. **Plan gate:** For non-trivial or issue-driven work, confirm a consolidated approved plan (matching
   `plan-review-receipt/v1` `artifact_sha256` and valid `repo_head`, with zero unconsolidated contradictory
   comments). Route missing, stale or unconsolidated plans through `.agents/skills/feature-dev/SKILL.md`
   and `.agents/skills/plan-review/SKILL.md` first. One-sentence self-contained changes need no issue; the
   pull request and scratch task list stand in for it.

## 2. Isolate in one sibling worktree

Create one sibling worktree off freshly fetched `origin/main` with its own target directory on the large
disk (`/mnt/data/cargo-target/pm-<slug>`). Never edit in the main checkout, and keep one primary writer
per worktree.

```bash
git fetch origin main && git worktree add /mnt/data/pm-<slug> -b feat/<slug> origin/main &&
  cd /mnt/data/pm-<slug> && export CARGO_TARGET_DIR=/mnt/data/cargo-target/pm-<slug>
```

## 3. Implement minimally, keep docs current and remediate inline

- Make the smallest complete change that solves the whole evidenced class, extends existing semantic owners
  and deletes dead/redundant code inside the blast radius. No speculative hardening or defensive wrappers.
- Follow `AGENTS.md` code rules: Rust `rust_decimal` / whole units (no floats for money/prices/fees), no
  narrowing `as` casts, bounded channels, no blocking I/O on async workers, fixed clocks/seeds/recorded
  inputs in tests (never the network), and sparse high-signal *why* comments with stale comments removed.
- Write focused deterministic tests beside each changed behavior and confirm they fail before the fix.
- **Inline remediation:** When you uncover a real defect inside the blast radius that would otherwise
  become a follow-up issue, fold a lightweight delta into the plan, get every added plan item reviewed,
  consolidate accepted edits into the issue body, renew the `plan-review-receipt/v1` whenever the approved
  issue body changes, and fix it in this same pull request. Only split out genuinely large or separately
  authorized work, and tell the owner why.
- **Mandatory documentation & contract sync:** Update every affected document (`AGENTS.md`, `README.md`,
  `docs/`, `research/`, strategy docs) in the same PR. After any skill edit, run
  `bash scripts/check_skill_parity.sh --sync` and `python3 scripts/check_documents.py`.
- Never commit secrets, `.env*`, raw market data, `.har` files, or scratch artifacts.

## 4. Verify by blast radius, audit deletions and pass local CI

1. **Change-type fast path while iterating:**
   - Rust crate edits: run narrow `cargo nextest run -p <crate> <test>` + `python3 scripts/check_layer_boundaries.py`.
   - Research harness / engine edits (`research/harness/`, `research/engine/`): run the deterministic
     fixture-only Python unit suite directly (`PYTHONPATH=research/harness/src python3 -B -m unittest discover -s research/harness/tests`),
     `bash -n research/harness/scripts/sandbox.sh`, and `cargo test --locked --manifest-path research/engine/Cargo.toml`
     (inheriting `CARGO_TARGET_DIR`). Use `sandbox.sh` for any run reading market data.
   - Docs/skills-only edits: run `bash scripts/check_skill_parity.sh`, `python3 scripts/check_documents.py` and `git diff --check`.
2. **Representative end-to-end proof:** Run the plan's non-live end-to-end command through real owners and
   consumers and inspect the asserted goal-bearing outputs (never rely on exit code or unit tests alone).
3. **Commit and audit deleted lines:** Stage intended paths explicitly by name, inspect
   `git diff --cached --name-status` and audit every removed line (`git diff --cached --merge-base origin/main --output-indicator-old='<' | grep '^<'`)
   to ensure no concurrent `main` change was accidentally reverted. Commit cleanly.
4. **Exact-commit local CI gate (mandatory before EVERY push):** On a clean worktree at the exact candidate
   `HEAD`, run:

```bash
python3 scripts/run_ci_suites.py local
```

   Read the process exit status itself (never through a pipe). Exit `0` is required with zero exceptions.
   A failure is yours unless reproduced on an untouched `origin/main` checkout; fix flaky tests instead of
   rerunning them.

## 5. Independent adversarial code review (delta-only follow-ups)

1. Read the entire `origin/main...HEAD` diff yourself first and cut anything unnecessary.
2. Assign independent read-only reviewers by risk: one for ordinary/doc changes; two independent reviewers
   for money, live orders, venue adapters, risk/netting/SMP, stored data, concurrency, research firewalls
   or deployment scripts. Give them the exact diff, plan and acceptance criteria (withholding verdict),
   asking them to attack correctness, edge cases, reuse, layer boundaries, simplicity and test proof.
3. Verify every finding directly against the diff and apply `.agents/skills/plan-review/SKILL.md` §5
   anti-churn rules:
   - Fix every verified realistic `Blocking` finding in one batch, commit cleanly and rerun affected gates
     plus `python3 scripts/run_ci_suites.py local`.
   - Decline synthetic faults, out-of-scope suggestions and speculative wrappers with explicit one-line
     evidence reasons.
   - Scope every follow-up review **strictly to the unreviewed fix delta and directly affected integration
     invariants** unless a fix changed scope, architecture, authority or a shared contract.
   - Stop on substance once every verified realistic `Blocking` finding is fixed, locally gated and
     independently approved. If a third round still finds blocking defects, simplify the design.

## 6. Sync, push, open one pull request and verify hosted CI

1. Read new issue/PR comments. Fetch `origin/main`; if `main` moved, merge it cleanly (never force-push
   over shared history), rerun affected verification + end-to-end proof + exact-commit
   `python3 scripts/run_ci_suites.py local` and delta-review any non-trivial integration diff.
2. Push the exact verified commit and open (or update) **one pull request** targeting `main` via a
   byte-safe `--body-file` outside the repository (delete the temp file after confirming the hosted body).
   Use `Refs #<N>` (not `Closes #<N>`) so the issue closes only after hosted `main` CI and any deployment
   finish. Include the sections required by [references/commands.md](references/commands.md).
3. Watch every hosted check on the exact head commit (`gh pr checks <pr> --watch --fail-fast`) and scan
   issue comments, PR comments and inline review threads. On any hosted failure, diagnose root cause, fix
   locally, pass `python3 scripts/run_ci_suites.py local`, delta-review and push once.

## 7. Merge, verify hosted `main`, deploy if applicable and clean up

1. Immediately before merge, re-fetch `origin/main`, confirm `git merge-base --is-ancestor origin/main HEAD`,
   re-scan comments and review threads, and squash-merge the exact verified head
   (`gh pr merge <pr> --squash --match-head-commit "$(git rev-parse HEAD)"`).
2. Watch every hosted workflow run on the merge commit on `main` (`gh run list` + `gh run watch`) until
   green. Never declare done while `main` CI is running or red.
3. **Deployment gate:** Follow `.agents/skills/operate/SKILL.md` and `AGENTS.md` ("Production"). Because
   copy trading is switched off by owner directive (`2026-12-24`), do **not** deploy to or start stopped
   production services unless the owner explicitly directs it; state clearly when nothing is deployed and
   why. When live production deployment IS authorized and affected, deploy and verify live acceptance
   points before closing.
4. Update the driving issue with the merged commit SHA, PR link, verification proof, review dispositions
   and deployment status; close it only when every acceptance criterion is met (otherwise state exactly
   what keeps it open).
5. Clean up conservatively: fast-forward the primary checkout only if clean on `main`, remove only clean
   task-owned worktrees (`git worktree remove`), delete merged local/remote feature branches, remove
   `/mnt/data/cargo-target/pm-<slug>` and remove temporary scratch files created for this cycle.

## 8. Owner report

Report in concise plain language: what changed (including docs), how you know it works (local & hosted CI
plus end-to-end proof), every declined review finding with its reason, checks you could not run, shortcuts
taken (`none` if none), deployment/issue status, and anything left for the owner.
