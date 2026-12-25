---
name: feature-dev
description: >-
  Use when asked to plan, spec or design a change to this repository before it is built, or to file
  an issue for one: "feature spec", "plan a fix", "spec out X", "design before building", "file an
  issue for X". Not for writing code, and not for judging a plan that already exists.
---

# Feature specification

Turn a request into one self-contained, evidence-backed, implementation-ready plan that another agent can
build without guessing. Stop at the first applicable endpoint:

1. one independently reviewed GitHub issue filed or updated on this repository;
2. an existing open issue or pull request verified to cover the request;
3. an evidence-backed no-change conclusion when current code, tools or data already satisfy the goal;
4. the exact reviewed title, body and filing blocker if GitHub publication is unavailable or out of scope.

Write no production code here. Short, isolated read-only probes or throwaway experiments outside the
repository (cleaned up immediately after) are allowed only to settle a material fact. Never touch
production state, live credentials, sealed holdout data or brokerage/exchange orders. `AGENTS.md` applies
without restatement.

## 1. Bind state and understand the request

1. Record local `HEAD`, `origin/main`, clean-tree status, active worktrees and open issues/pull requests.
   (If the active `gh` account cannot resolve the repository, retry the single read with an ephemeral token
   for the repository owner account without printing or persisting it.)
2. Write one crisp sentence naming the observable after-state: what is true afterwards that is not true
   now. Preserve the original intent and spirit of the request.
3. Treat a named market, series, wallet, venue quirk or error as an example. Identify the whole class it
   belongs to and measure its scope from primary evidence.
4. Check whether `origin/main`, an open pull request, an active worktree or an un-deployed merge already
   solves it. If so, report the evidence and stop.
5. Answer explicitly before designing: **Can we accomplish the goal with the tools and data already
   available?** Name the strongest simpler repository-native reuse and, when underfit is a risk, the
   strongest complete class-level alternative.

## 2. Close every evidence gap before designing

Inspect the highest applicable authority first (code/tests/config/schema at `origin/main` → live read-only
state/logs → checked-in docs & official vendor specifications → secondary sources only when unavoidable).
Follow behavior end to end from input through every caller, consumer, persisted store and replay path.

Complete both inventories defined in `.agents/skills/plan-review/SKILL.md` before finalizing the design:

- **Material-claim ledger:** every premise that can change behavior, ownership, contracts, money, risk,
  venue fees/settlement, replay determinism, research firewall/holdout isolation, CI or operator impact —
  each paired with a falsifier and primary evidence (`path:line`, command or query).
- **Named-surface inventory:** every referenced path, crate, symbol, CLI flag, config key, schema, script,
  test, package, workflow and numeric claim verified directly. When a rule targets a concrete set of
  markets, series, accounts or datasets, verify each member's own state rather than assuming uniformity.

Delete temporary probes before finishing. Record genuinely unavailable proof honestly as
`Checked / Showed / Unknown / Needed`.

## 3. Choose the minimum-complete, class-level design

Optimize together for intent fidelity, correctness, reuse, repository precedent, structural simplicity and
clarity — rejecting over-engineering and shortcuts equally:

- **Smallest complete class fix:** Extend the right semantic owner and every affected consumer. Delete
  dead code, redundant fallbacks, duplicate owners and stale comments inside the blast radius.
- **No speculative hardening:** Add a guard, retry, fallback, wrapper or config knob only when required by
  a binding contract or direct current-revision evidence (reproduction, call path or observed failure).
- **Respect repository invariants (`AGENTS.md`):**
  - Layer boundaries (`scripts/check_layer_boundaries.py`): `platform/` never depends on `venues/` or
    `strategies/`; `venues/<venue>/` never depends on `strategies/` or another venue; `source-*` never
    depends on `venue-*`; strategies never depend on each other; production never depends on `research/`.
  - Rust production paths use `rust_decimal` or whole units (never floats) for money, prices,
    probabilities, quantities and fees; no narrowing `as` casts; bounded channels with explicit full policy;
    no blocking I/O or heavy compute on async workers.
  - Paper, shadow and live share one signal, one risk/sizing path and deterministic replay inputs.
  - Any new third-party dependency requires explicit justification against stdlib/existing crates, lockfile
    ownership (`Cargo.toml`/`Cargo.lock` or Python requirements), and `cargo deny` / import acceptance proof.
- **One consolidated plan:** Deliver in one phase unless a proved deployment, migration, compatibility or
  owner-authorization boundary forces a split where every intermediate phase is independently verifiable
  and safe.
- **Ask only owner-owned decisions:** Settle technical facts from evidence. Ask the owner (numbered
  questions, lettered options, one marked recommendation, plain words) only when a choice changes
  behavior, capital/risk, live activation, protected access, sealed holdout policy or external spend.

## 4. Write the consolidated plan

Keep it dense and free of filler; delete every sentence an implementer does not need. Include:

1. **Goal & non-goals:** observable after-state, user/operator impact and explicit exclusions.
2. **Reuse check:** answer to *"Can we accomplish this with existing tools and data?"*, strongest simpler
   alternative rejected (and why), and blast-radius deletions/simplifications.
3. **Verified evidence & resolved decisions:** numbered primary-source facts, resolved defaults and any
   remaining `Checked / Showed / Unknown / Needed` gaps.
4. **Design & surface budget:** exact owned files/crates/schemas, contracts, dependency changes (if any),
   failure/recovery semantics, documentation updates (in the same PR) and affected consumers.
5. **Acceptance checks & verification:** concrete observable checks with exact commands, inputs and
   asserted goal-bearing outputs — including representative non-live end-to-end proof (imports, unit tests
   or exit codes alone are insufficient), `python3 scripts/run_ci_suites.py local`, and post-deploy live
   checks where applicable.
6. **Operator steps & rollback:** exact minimal-downtime, resumable steps (prefer non-quiescent options
   and agent-executable steps) plus rollback; write `none` if none apply. Respect the standing rule that
   production trading services stay off unless the owner explicitly directs starting them.
7. **Impact:** capital/risk, venue fees/settlement, replay determinism, stored data, research firewall and
   overlap with open work.

## 5. Independent review and byte-safe filing

1. Step back and audit the draft: is this the simplest, cleanest minimum-complete design, or just the first
   one that worked? Cut excess surfaces and prose.
2. Run independent read-only adversarial review bound by path to `.agents/skills/plan-review/SKILL.md`
   (one reviewer for routine/doc work; two independent reviewers for money, live orders, venue adapters,
   risk/netting/SMP, stored data, concurrency, research firewalls or deployment scripts). Withhold any
   desired verdict.
3. Verify every finding directly, consolidate accepted changes into one clean body (never contradictory
   append-only comments), and run delta-only follow-up rounds per `plan-review` anti-churn rules until
   every assigned reviewer and you approve the exact final bytes. If two consecutive delta rounds mainly
   debate prior-round additions, simplify or cut scope instead of looping.
4. Recheck open/closed issues and pull requests for duplicates immediately before filing. Write the exact
   approved body to a temporary file outside the repository, file or update via `gh issue create --body-file`
   (or `gh issue edit --body-file`), verify the hosted body SHA-256 matches the approved body, remove the
   temporary file, and post a compact receipt comment:

```text
plan-review-receipt/v1
artifact_sha256: <SHA-256 of exact issue body bytes>
repo_head: <reviewed git HEAD>
verdict: approve
```

5. Summarize for the owner in a few plain lines: what changes, what it risks or costs, and the issue link.
   Stop unless the owner also asked to execute `dev-cycle`.
