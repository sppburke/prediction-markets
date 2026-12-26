---
name: plan-review
description: >-
  Use when a plan, spec, design or issue that has not been built yet must be judged or improved before
  anyone writes code: "plan review", "is this ready", "review the issue". Strictly read-only: returns an
  evidence-backed verdict and exact deltas. Not for reviewing code, a branch or a pull request.
---

# Plan review

Strictly read-only adversarial adjudication of one exact, unimplemented plan (a hosted GitHub issue or a
local draft). Never edit repository files, rewrite the artifact in place, mutate GitHub issues, touch
production or sealed holdout data, or recursively launch another plan review. Isolated temporary read-only
probes outside the repository are permitted to settle a factual claim and must be removed immediately.
`AGENTS.md` applies without restatement.

Two roles exist: a **reviewer** inspects and reports only; the **caller** verifies findings, consolidates
accepted deltas into the plan and decides convergence. If another agent launched you, you are a reviewer.

## 1. Bind the exact artifact

1. Read `AGENTS.md`, the consolidated plan body, all comments and the code/docs/tests it touches.
2. Compute and record `artifact_sha256`, local `HEAD`, `origin/main` and clean-tree state.
3. Comments are context or review receipts, never authority over contradictory body text; contradictory
   append-only amendments cannot earn `approve` until consolidated into the body. Missing body means
   `blocked`.
4. If a `plan-review-receipt/v1` comment already exists, check whether its `artifact_sha256` and
   `repo_head` still match the current body and blast radius.

## 2. Complete both inventories before issuing a verdict

Finish both inventories completely even after finding a verdict-determining defect:

1. **Material-claim ledger (`N = S + C + G`):** enumerate every premise that can alter behavior, ownership,
   contracts, venue fees/settlement, money/risk, replay, research firewall/holdout integrity, CI, operator
   downtime or proof. Precommit a falsifier and resolve each row once to `supported`, `contradicted` or
   `evidence-gap` from primary evidence. Check set claims per member.
2. **Named-surface inventory (`X/Y`):** verify every cited path, crate, symbol, CLI command, config key,
   schema, package, workflow and numeric claim against disk or live read-only probe. Promote consequential
   mismatches into the material ledger.

On a valid delta re-review (§5), both inventories cover only the admitted delta and directly affected
integration invariants.

## 3. Challenge reuse, simplicity, safeguards and proof

Answer explicitly: **Can we accomplish the goal with the tools and data already available?**

- Compare against (a) the strongest simpler repository-native reuse and (b) the strongest complete
  class-level design when the proposal risks hard-coding an example or splitting ownership.
- **Cut bloat & speculative hardening:** Challenge every new crate, file, abstraction, script, wrapper,
  fallback, retry, config knob, phase and follow-up. A safeguard without a binding contract or direct
  current-revision evidence (`path:line`, reproduction or observed failure) is over-engineering.
- **Blast-radius cleanup:** Identify dead code, stale comments or duplicate paths inside the blast radius
  that should be deleted alongside the change.
- **Integrated proof bar:** Any runtime- or workflow-changing plan must name a concrete non-live
  end-to-end command, representative inputs and asserted goal-bearing outputs through real owners and
  consumers (imports, unit tests or exit codes alone are `Blocking`).
- **Dependency bar:** Any proposed third-party crate or package requires necessity over stdlib/existing
  deps, lockfile owner and planned `cargo deny` / compile / import acceptance proof.

## 4. Apply proportional domain gates

Audit only domains the plan touches:

- **Workspace architecture & Rust hygiene:** `scripts/check_layer_boundaries.py`, `rust_decimal` / whole
  units (zero floats on money/prices/probabilities/fees), no narrowing `as` casts, bounded channels with
  full policy, zero blocking work on async workers, `scripts/run_ci_suites.py` coverage.
- **Venue & market-physics correctness (Kalshi Events/Perps, Polymarket US, Crypto.com US):** exact live
  fee schedules (post-Dec-31 standard rates, zero promo dependence), settlement clock & averaging windows
  (e.g., Kalshi `[T-60, T]` vs PM US `[T-60, T-1]` BRTI), maker vs taker queue/markout realism, tick/size
  rounding, self-match prevention (`taker_at_cross` / FIX / `stp_id`), centralized risk/netting writer,
  written Participant Agreement §19 archival approval before any plan enables Polymarket US production
  recording (`research/recorders/polymarket_us_ws.py --confirm-s19-approved`), and signed Equivalence
  Certificates before any cross-venue basis arb.
- **Replay, logging & state:** append-only hash-chained `platform/event-log`, exact recorded inputs
  (source, venue time, receive time, format/code version, payload hash), crash recovery without duplicate
  order sends, zero live-production activation without explicit owner words.
- **Research harness & statistical integrity (`research/harness/`):** 3-way physical data firewall
  (`dev_train` / `private_exam` / `sealed_holdout`), `sandbox.sh` isolation & `255 GiB` disk floor,
  `REGISTRATION.sha256` lock, causal truncation/perturbation tests, honest trial counts, multiple-testing
  control (BH / Romano-Wolf), per-book correlation `max(|rho_daily|, |rho_trade|) <= 0.35` against each
  retained incumbent separately, and outcome-blind `execution_physics.v1`.
- **Docs & skill contracts:** `scripts/check_documents.py` (every named path exists), host-neutral skills
  synced via `scripts/check_skill_parity.sh --sync`, and `docs/` describing current reality only.

## 5. Anti-churn convergence rules

Apply and report compliance in every round:

1. **Realistic-impact calibration:** Grade `Blocking` ONLY for concrete, reachable failures on well-formed
   inputs or ordinary failures with material consequence to correctness, money, risk, replay, live safety,
   research or holdout integrity, contracts or proof. Contrived faults, never-observed malformed inputs and
   synthetic harness attacks are at most `Consider` (never `Blocking` or `Should Fix`) unless they show a
   realistic path to capital loss, secret exposure or holdout corruption.
2. **Delta-only re-reviews:** Round 1 is full. Later rounds require the predecessor bundle (prior artifact,
   prior findings and dispositions) and review ONLY prior dispositions, the exact net delta and unchanged
   text whose meaning the delta alters. Settled sections stay settled unless the delta alters scope,
   architecture, authority or a shared contract.
3. **Explicit declined dispositions:** Every finding ends as `accepted`, `declined` (one-line evidence
   reason) or `deferred`. Declined items stay closed unless new primary evidence disproves the decline.
4. **Anti-wrapper churn:** Fix owning behavior directly; reject wrapper shells, duplicate validators or
   defensive patches stacked to appease prior comments.
5. **Surface-budget drift check:** Round 1 sets the justified surface budget. Flag scope/file/mechanism
   creep on re-reviews; if two consecutive delta rounds mainly debate prior-round additions, stop looping
   and recommend simplifying or cutting scope.

## 6. Severities, deltas and verdict precedence

- **Blocking:** proved material defect in intent, correctness, money/risk, replay, live safety, holdout
  integrity, contracts, rollback or authoritative proof. Every contradicted material claim is `Blocking`.
- **Should Fix:** non-material exact correction to clarity, ownership, comment consolidation or handoff.
- **Consider:** optional simplification, trade-off or non-realistic synthetic observation (non-gating).
- **Evidence Gap:** unresolved proof state (`Checked / Showed / Unknown / Needed`), tracked separately.

Every `Blocking` and `Should Fix` finding cites primary evidence and supplies one minimal structured delta
(`operation: add|replace|delete|move`, `target`, `supersedes`, `replacement`) that itself passes reuse and
simplicity checks.

Apply exact verdict precedence after both inventories finish:

1. any `Blocking` finding or contradicted material claim → **`reject`**;
2. else any exhausted material `Evidence Gap` → **`blocked`**;
3. else any `Should Fix` → **`approve with revisions`**;
4. else → **`approve`**.

## 7. Reviewer output format

```text
COVERAGE: material_claims N = S + C + G | named_surfaces X/Y | artifact_sha256 <sha> | repo_head <sha> | round <full|delta>
VERDICT: approve | approve with revisions | reject | blocked — one-sentence precedence reason
REUSE_AND_SIMPLICITY: answer to existing-tools/data check; strongest simpler alternative; complexity (under-engineered|minimum-complete|over-engineered); removable bloat
BLOCKING:         # omit if empty
1. [claim] — evidence — trigger & realistic consequence — delta (op/target/supersedes/replacement)
SHOULD_FIX:       # omit if empty
1. [claim] — evidence — delta (op/target/supersedes/replacement)
CONSIDER:         # omit if empty
1. [tradeoff/simplification]
EVIDENCE_GAPS: None | Checked / Showed / Unknown / Needed
ANTI_CHURN: round, reviewed delta fingerprint, dispositions/declines, surface-budget drift
```

## 8. Caller convergence procedure

1. Assign reviewers by risk (one for ordinary/doc changes; two independent reviewers for money, live
   orders, venue adapters, risk/netting/SMP, stored data, concurrency, research firewalls or deployment).
2. Verify every finding yourself against primary evidence. Accept what is proved; decline guesses, taste
   and speculative guards in one line each. When a finding exposes fragility, simplify or delete before
   patching.
3. Consolidate accepted edits into the plan body so old and new versions never coexist.
4. Run delta-only re-reviews with the predecessor bundle until every reviewer and you independently reach
   `approve` on the exact final bytes. If a third round still finds blocking defects, stop patching and
   redesign simpler (or escalate the exact trade-off to the owner).
