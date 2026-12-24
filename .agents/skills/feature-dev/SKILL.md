---
name: feature-dev
description: >-
  Use when asked to plan, spec or design a change to this repository before it is built, or to file
  an issue for one: "feature spec", "plan a fix", "spec out X", "design before building", "file an
  issue for X". Not for writing code, and not for judging a plan that already exists.
---

# Feature spec

Turn a request into one plan that someone else could build without asking you anything. The plan lives in
a GitHub issue. Write no production code here; short throw-away experiments are fine.

## 1. Understand the request

- Write one sentence: what is true afterwards that is not true now. It heads the plan, and every part of
  the plan has to serve it.
- Treat a named wallet, market or error as an example. Find the class it belongs to and measure it: how
  often, since when, at what cost.
- Check whether it is already done: `origin/main`, open pull requests, recent issues, and the version
  production runs. If it only needs deploying, or no longer happens, say so and stop.

## 2. Find the facts

- Follow the behavior through the code from input to effect, and read every caller of what would change.
- For each fact the plan rests on, look first for evidence against it. Note the source: file and line,
  command, query.
- Settle every open point now, with read-only checks or isolated experiments. A finished plan has no
  "to be verified". Remove the experiments.
- If an outside service is involved, open its official documentation. Where `docs/15-SOURCES.md` differs, the
  plan corrects it.

## 3. Choose the design

- Ask first: can we reach the goal with the tools and data we already have? Then: what can be deleted?
- Take the smallest set of changes that solves the whole class, including tests, documents, deployment
  and undo. Leave out extras. One plan, no follow-ups, no phases unless one part must be live before the
  next can start.
- Compare it with the strongest simpler design and write down why that one falls short. If you can't,
  use the simpler one.
- Plan a guard, fallback or retry only for a failure that the code, a reproduction or a failing test proves.
- Ask the owner only what evidence cannot settle and what changes behavior, money or risk. Decide the
  rest and note it.

## 4. Write the plan

Keep it short and dense. Use these parts:

1. **Goal**: the sentence from step 1, and what the owner will notice.
2. **Evidence**: numbered facts with their sources.
3. **Design**: changes by file, what is reused, what is deleted, the simpler design you rejected and why.
4. **Acceptance checks**: things one can observe, each with the command or query that shows it. One runs
   the change from end to end before the merge; one shows it working in production after the deployment.
5. **Operator steps**: who runs what and where, how to resume after an interruption, how to undo. Look for a
   way that never stops production; if there is none, make each stop as short as it can be and say how long it
   lasts. Prefer steps an agent may do itself. Write "none" if there are none.
6. **Impact**: money and risk, replay, stored data, other open work.
7. **Out of scope**: only what a reader would otherwise expect.

Then step back: is this the best design, or the first one that worked? Delete every sentence a builder
does not need.

## 5. Review and file

1. Run `plan-review` on it until every reviewer and you approve.
2. Search the open issues for the same goal. File the plan with `gh issue create --body-file <file>`, or
   update the existing issue.
3. Tell the owner in a few plain lines what will change and what it costs, with the link. Continue with
   `dev-cycle` if the owner asked for the change itself.
