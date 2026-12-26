# Result Log: `<pack_name>`

- **Reserved trial ID(s):** `<trial_id_0[, trial_id_1...]>`
- **Verdict:** `SURVIVED_DEV | KILLED_FEES | KILLED_MARKOUT | KILLED_DELAY | KILLED_LEAKAGE | KILLED_CORRELATION | KILLED_CAPACITY | KILLED_OVERFIT | NULL | FAILED`
- **Dev-train window(s):** `<dataset: YYYY-MM-DD .. YYYY-MM-DD>` (per `research/harness/configs/datasets.json`)
- **Total trials evaluated (honest count):** `0`
- **Mechanism-first gate verified:** `PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>`
- **Causality suite (`>= 5` probes + failing peeking negative control):** `PASS | FAIL`

## Summary Table

| Arm | Trades | Net EV (c) | `1.5x` Stress EV (c) | Delay EV (c) | Brier / LogLoss / ECE | 100ms / 1s / 5s Markout (c) | Queue / Cancel | H1 / H2 EV | Worst-Wk / LOWO | Plateau | BH / maxT | Verdict |
|---|---:|---:|---:|---:|---|---|---|---|---|---|---|---|
| `arm_0` | — | — | — | — | — | — | — | — | — | — | — | — |

## Failure Diagnostics & Distilled Design-Slice Lesson

Record every killed arm, failure cause, and proposed design-slice lesson truthfully here (never exam/holdout
data); the host coordinator then closes the reservation and distills it into
`research/memory/RESEARCH_PRIORS.md` via:

```bash
PYTHONPATH=research/harness/src python3 -B -m pm_harness complete \
  --trial-id "$ID" --verdict "$VERDICT" --lesson "$LESSON" --distill-priors
```
