---
name: deep-review
description: >-
  Use when a major architecture plan, multi-venue risk or execution change, high-stakes strategy
  graduation audit, or critical pull request requires multi-lens, multi-round adversarial cross-examination
  until evidence-backed convergence ("deep review", "panel review", "cross-check reviewers"). Not for
  routine single-pass reviews; use plan-review or dev-cycle directly for those.
---

# Deep review

Adjudicate a high-stakes plan, GitHub issue, strategy graduation package or pull request using multiple
independent expert lenses across cross-examination rounds until every surviving point is backed by
primary evidence. `AGENTS.md` applies without restatement.

## 1. Method vs. orchestration boundary

This skill owns **panel topology and convergence**; the governing rubric comes from the underlying skill
(read it completely first):

- Unimplemented plan, spec or GitHub issue → `.agents/skills/plan-review/SKILL.md` (verdict precedence,
  inventories, structured deltas, anti-churn rules).
- Pull request, branch or diff → `.agents/skills/dev-cycle/SKILL.md` §5 (code review rubric, layer
  boundaries, Rust/Decimal/replay/safety checks, anti-churn rules).
- Strategy graduation or portfolio admission audit → `.agents/skills/strategy-portfolio/SKILL.md` (locked
  manifest verification, zero-shared-code reproduction, correlation/capacity/markout gates).

Only the primary orchestrator launches read-only reviewer lenses. Delegated reviewers inspect and report
only: they never edit files, post to GitHub, mutate production or spawn nested reviewers.

## 2. Round 1 — Independent parallel lenses

1. Snapshot the exact artifact (`artifact_sha256` and `repo_head` / `base..head` SHAs). Re-verify before
   concluding; if either moved, review the delta explicitly.
2. Assign 2–4 distinct read-only lenses matched to the risk surface:
   - **Lens A — Architecture, Reuse & Simplicity:** global optimum, strongest simpler repository-native
     counterfactual, layer boundaries (`platform/` / `venues/` / `strategies/` / `research/`), durable
     surface budget and removable bloat.
   - **Lens B — Market Physics, Money & Concurrency:** venue fees (post-Dec-31 standard rates), settlement
     clock/averaging boundaries, `rust_decimal` / exact units, single risk writer, internal netting, SMP,
     idempotent order state, crash recovery and failure modes.
   - **Lens C — Causality, Firewall & Proof:** 3-way data split integrity (`dev_train` / `private_exam` /
     `sealed_holdout`), lookahead/leakage traps, statistical validity, replay determinism and integrated
     end-to-end verification.
   - **Lens D — Operations & Blast Radius (when runtime/deploy touched):** callers, stored data/migrations,
     rollback, host resource caps, secret isolation and minimal-downtime procedures.
3. Give every lens a self-contained prompt containing the exact artifact, `repo_head`, `AGENTS.md`
   constraints, evidence rules (cite `path:line` or exact command; precommit a falsifier per finding; zero
   speculative hardening), the governing output contract, and its top three highest-conviction points.
4. Perform your own primary-source verification pass in parallel on the most load-bearing claims so Round 2
   includes independent evidence no lens saw.

## 3. Between rounds — Orchestrator verification

Verify every candidate finding directly against code, data, logs or specs before carrying it forward. Drop
unverified claims, guesses, taste and speculative wrappers immediately; you adjudicate the reviewers rather
than passing prose through unchanged.

## 4. Round 2 — Cross-examination brief

Send one identical, anonymized cross-examination brief (`R1`/`R2`/`R3`) to each lens containing:

- **Settled:** verified true claims and confirmed defects with primary evidence (do not re-litigate).
- **Contested:** mutually incompatible fixes or split verdicts as numbered questions; instruct each lens
  not to defer merely because another reviewer claimed it.
- **New evidence:** facts surfaced by your own direct verification.
- **Self-critique prompt:** ask each lens what Round 1 overstated, missed or got factually wrong.

## 5. Round 3+ — Convergence and consensus attack

Shrink scope strictly to remaining splits and ask at least one question **attacking the emerging
consensus** (to catch over-correction or wrapper churn). Stop as soon as remaining differences are either
resolved or strictly evidence-gated (everyone agrees on the exact measurement/fact that would settle it).
Two to three rounds is normal; cap cross-examination of a single frozen artifact at five rounds and record
residual evidence-gated disagreements cleanly (revised plans still follow `plan-review`'s three-round
redesign rule).

## 6. Consolidated output

Produce one concise, orchestrator-verified verdict (or single GitHub issue/PR comment when requested):

- Verdict per governing skill precedence and exact required changes;
- Verified findings grouped by consequence with primary citations (`path:line` or command) and minimal
  structured deltas;
- Key claims that survived falsification (so authors do not re-argue settled points);
- Declined findings with one-line evidence reasons and any residual evidence-gated disagreements;
- Provenance: lenses × rounds, reviewed `artifact_sha256` / `repo_head`, and any fallback if fewer
  independent reviewers were available.

Reserve `deep-review` for genuinely major changes; use `plan-review` or `dev-cycle` directly for ordinary
work.
