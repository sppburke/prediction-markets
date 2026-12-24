---
name: dev-cycle
description: >-
  Use when asked to build, fix, ship or "dev cycle" a specific change in this repository, through
  merge and deployment. Not when the request ends at a plan, a review, a diagnosis or a local edit.
---

# Dev cycle

Take one agreed change from its plan to working in production, in one worktree and one pull request.
[references/commands.md](references/commands.md) has the exact git and GitHub commands; read it before
the first push.

Keep a task list in a scratch file outside the repository. Update it as you go, so that you or another
agent can resume after an interruption.

## 1. Start

1. Read the issue and every comment. List open pull requests, `feat/*` branches and worktrees, with their
   uncommitted changes. If someone touches the same files or behavior, propose an order in a comment on both
   sides before you write code.
2. Confirm on a fresh `origin/main` that the change is still needed. If it is done or obsolete, show the
   evidence and stop.
3. Get a reviewed plan: use the approved one in the issue if `main` has not moved under it, otherwise run
   `feature-dev` with `plan-review`. A change that one sentence describes completely needs no issue: the pull
   request takes its place in every step below, and until that is open your task list does.
4. Create the worktree and give it its own build folder.

## 2. Build

- Change the smallest number of places that solves the whole problem. Write each test next to the
  behavior it proves, and see it fail without the change.
- Add side issues to the plan, have that part reviewed, and fix them in the same change. Open an issue only for
  something big.
- Change the documents that describe what you changed.
- When you finish a part or leave the plan, read the new comments and say so on the issue.

## 3. Review the code

1. Read the whole diff yourself first. Look for what can be deleted.
2. Pick reviewers by risk: one for ordinary changes, documents included; two, working independently, for
   money, live orders, stored data, concurrency and deployment scripts. Give them the diff and the plan. They
   change nothing, report only defects they can show, and also answer: what here is unnecessary, and what
   existing code or tool does it already?
3. Check each finding yourself. Fix what is shown. Decline guesses and added scope, and note why. If the
   finding is in code a review asked for, consider deleting that code.
4. Later rounds cover only what changed since the last one. Stop when every reviewer and you approve
   independently. If a third round still finds blocking defects, simplify the design.

## 4. Prove it, then push

1. Commit. On that exact commit, `python3 scripts/run_ci_suites.py local` must exit 0. Read the exit
   status itself, not a filtered log. A failure is yours until you reproduce it on an untouched
   `origin/main`; a flaky test gets fixed, not rerun.
2. Run the change from end to end and check every acceptance point that does not need production.
3. Read new comments. Fetch `main`; if it moved, merge it and start this step again.
4. Push and open one pull request, with the body described in `commands.md`.

## 5. Merge

1. Wait for every check. If one fails, find the cause before anything else runs; fix it locally, repeat
   step 4 and push once.
2. Right before the merge, read new comments and make sure `main` has not moved.
3. Squash-merge exactly the commit you tested. Keep the branch until every run on `main` is green.

## 6. Deploy and check

Merged is not done. Use `operate` to deploy to every host the change affects, then check the remaining
acceptance points in production. Nothing to deploy? Say so and why.

## 7. Finish

1. Write the outcome on the issue: what shipped, the proof, what differs from the plan. Close it, or say
   exactly what keeps it open and what will close it.
2. Remove the worktree, the branch, the build folder, containers and scratch files you created.
3. Tell the owner: what changed, how you know it works, findings you declined, checks you could not run,
   shortcuts taken ("none" if none), why an issue stays open and what will close it, and anything left for them.
