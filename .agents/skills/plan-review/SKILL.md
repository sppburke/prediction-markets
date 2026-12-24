---
name: plan-review
description: >-
  Use when a plan, spec, design or issue that has not been built yet must be judged or improved before
  anyone writes code: "plan review", "is this ready", "review the issue". Not for reviewing code, a
  branch or a pull request.
---

# Plan review

There are two roles. A **reviewer** reads and reports: it changes nothing, posts nothing and starts no
other reviewers. The **caller** checks the findings, improves the plan and decides when it is done. If
another agent started you, you are a reviewer.

## Reviewer

Read `AGENTS.md`, the plan with its comments, and the code it touches. Answer with evidence: file and
line, or a command and its output.

1. Is it already done, merged but not deployed, or no longer needed?
2. **Can we accomplish the goal with the tools and data already available?** Name the smallest change that
   would do it.
3. Does the plan solve the whole class behind the request, and nothing else?
4. Is every fact in it true at the current `origin/main`? Check each cited file, line, name, number and
   command. Look first for what would disprove the plan's main claim.
5. What can be removed, from the plan and from the code it touches?
6. What breaks: callers, stored data, replay, money, an interruption halfway, another agent deploying at
   the same time?
7. Could someone build, test, deploy and undo this from the text alone? Does each acceptance check prove
   what it claims?

Report a finding only if you can show it: the claim, the evidence, what goes wrong in practice, the
smallest fix. Taste, wording, "consider also", and guards against failures nobody has seen are not
findings. Finish the whole list even after you find a serious defect.

```text
VERDICT: approve | approve with changes | reject
1. [blocks | should fix] claim — evidence — consequence — smallest fix
CAN BE REMOVED: ...
CHECKED AND CORRECT: ...
COULD NOT CHECK: what, why, and what would settle it
```

"Blocks" means built as written it would do the wrong thing, lose money or data, or fail.

## Caller

1. Pick reviewers by risk: one for ordinary changes, documents included; two, working independently, for
   money, live orders, stored data, concurrency and deployment scripts. Give them the plan, the questions above and the rule
   that they change nothing. Do not give them your conclusion.
2. Check every finding yourself. Accept what is shown. Decline guesses, taste and added scope in one line
   each. If a finding shows that a part is fragile, try to delete or simplify that part before you patch
   it.
3. Change the plan itself, so that it never holds both the old and the new version. Do it without being
   asked, unless the owner wanted the verdict only.
4. Run the next round on **the changed parts only**, with the earlier findings and what you did about
   each. Settled points stay settled.
5. Finish when every reviewer and you approve independently. "Approve with changes" counts once exactly
   those changes are in.
6. If a third round still finds blocking defects, the design is too complicated. Go back and simplify it
   instead of patching on.
7. If the plan has an issue, read its newest comments, then put the approved text there. Otherwise hand it back
   to `feature-dev`.
