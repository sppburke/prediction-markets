# Result Log: `<pack_name>`

- **Status:** `IN_PROGRESS | SURVIVED_DEV | KILLED | NULL`
- **Dev-train window:** `<YYYY-MM-DD .. YYYY-MM-DD>` (strictly `<= 2026-11-30`)
- **Total trials evaluated (honest count):** `0`
- **Mechanism-first gate verified:** `pm_harness check-mechanism research/packs/<pack>`

## Summary Table

| Arm | Trades | Net EV (bps) | Brier Edge | 100ms / 1s / 5s Markout (c) | Delay EV (bps) | H1 / H2 EV | Plateau | Verdict |
|---|---:|---:|---:|---|---:|---|---|---|
| `arm_0` | — | — | — | — | — | — | — | — |

## Failure Diagnostics & Distilled Design-Slice Lesson

Record every killed arm and failure cause truthfully, then distill the verified design-slice lesson (never
exam/holdout data) into `research/memory/RESEARCH_PRIORS.md` via `pm_harness complete --distill-priors` or
`pm_harness distill-lesson`.
