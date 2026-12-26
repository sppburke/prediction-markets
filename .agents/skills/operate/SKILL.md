---
name: operate
description: >-
  Use for anything about the running system: "is it healthy", "why no trades", "what happened", a
  watchdog alert, a stopped ranking loop, deploying or installing a merged change, a restart, a
  changed setting, a paper P&L reset. Not for changing code; use dev-cycle for that.
---

# Operate the running system

> **Intentional shutdown (`AGENTS.md`, owner 2026-12-24):** Polymarket International copy trading
> (`pe-service`, `pe-site`, Forge `pe-rank-loop-15m5m`, and merlin monitoring) is **switched off on purpose**.
> Inactivity is expected, not a fault. Do **not** deploy, start, restore, or resume any of these services
> without the owner's explicit words. The active-state checklist and deployment procedures below apply only
> after explicit owner reactivation.

Look first, change little, and say what you saw. `AGENTS.md`, "Production", lists what needs the owner's
words. If you are a helper, you only look, and you never use `sudo` on a production host: a refused `sudo`
alerts the owner.

## Answer a question

1. Look now. Memory, an earlier session and a dashboard are not evidence.
2. Say the answer first, in plain words: "Yes. The last copy was at 1:30 AM." Then the one or two facts
   behind it, and what you are doing if something is wrong.
3. "No trades" has several causes. Check in this order: the service is up and ready; the ranking is
   recent; the followed wallets traded at all; their buys were refused, and with which recorded reason. The block
   below the table answers the last two for today.

| Question | Command (all read-only) | Good answer |
|---|---|---|
| Is the trading service ready? | `curl -s http://82.22.32.225:8080/health/ready` | `"ready":true`. Otherwise it names reasons; `strategies/copy-trade/docs/service-runbook.md` explains them. Ready does not mean that a wallet has traded: see the last copy |
| Which version runs, since when? | `ssh -i ~/.ssh/id_personal sean@82.22.32.225 'systemctl show pe-service -p ActiveState -p NRestarts -p ExecMainStartTimestamp; pid=$(systemctl show pe-service -p MainPID --value); if [[ $pid =~ ^[1-9][0-9]*$ ]]; then "/proc/$pid/exe" --version \|\| echo "version check failed (MainPID=$pid)"; else echo "stopped (MainPID=$pid)"; fi'` | `active` (when reactivated), the revision you expect; `inactive` / `stopped` while switched off |
| Is the ranking loop running? | `ssh forge 'systemctl --user is-active pe-rank-loop-15m5m; journalctl --user -u pe-rank-loop-15m5m -n 5 -o short-iso --no-pager'` | `active`, a line from the last hours |
| When was the last ranking published? | database: `select batch_id, created_at, universe_size from ranking_batches order by batch_id desc limit 3` | the usual gap, no sudden drop in `universe_size` |
| When was the last paper copy recorded? (Live ones: table `live_fills`) | database: `select max(inserted_at), count(*) filter (where inserted_at > now() - interval '1 day') as last_day from paper_fills where side = 'buy'` | depends on the wallets; compare with the days before |
| Were copies missed? | `ssh merlin 'cd ~/.local/state/pe-watchdog/missed-copies && head -qn 1 $(ls 20*.md \| tail -n 3)'` | `CLEAN` for each of the last three days, yesterday included after 8:07 AM Central. A day without a report was not checked |
| Is the watchdog itself running? | `ssh merlin 'export PATH=$HOME/.local/bin:$PATH; hermes cron list \| grep -B1 -A9 "Name:      pe-watchdog"'` | no `[paused]`, a last run within a minute |

Database queries run from the main checkout, in a read-only session with a time limit. This way the password
stays out of the process list:

```bash
( set -a; . ./.env; set +a; . strategies/copy-trade/deploy/generation_common.sh
psql_service_db -X -c "SET default_transaction_read_only = on" -c "SET statement_timeout = '15s'" -c "<query>" )
```

Bounded recent sample of what the service did with followed wallets' trades since midnight Central, counted
by reason (newest 20,000 `no_copy_dispositions` and 5,000 `decision_pending` rows by `rowid`):

```bash
ssh -i ~/.ssh/id_personal sean@82.22.32.225 'bash -s' <<'E'
cd prediction-markets; db=$(sed -n 's/^PE_PAPER_STATE_DB_PATH=//p' .env); since=$(date -d 'TZ="America/Chicago" 00:00' +%s)
sqlite3 -readonly "$db" "SELECT count(*), reason FROM (SELECT * FROM no_copy_dispositions ORDER BY rowid DESC LIMIT 20000)
 WHERE recorded_at_unix >= $since GROUP BY 2 UNION ALL SELECT count(*), coalesce(json_extract(post_commit_inputs_json,
 '$.terminal.reason'), state) FROM (SELECT * FROM decision_pending ORDER BY rowid DESC LIMIT 5000)
 WHERE updated_at_unix >= $since GROUP BY 2 ORDER BY 1 DESC"
E
```

`paper_fill_committed` are our copies. `not_first_entry` is a later buy in a market the wallet already entered;
`not_an_entry` covers both non-opening buys and otherwise admitted first buys rejected during an ambiguous
same-second bucket. `series_recurrence:5m` is an out-of-scope market length. Because `decision_pending`
updates rows in place, this bounded `rowid` sample is diagnostic only; use the `paper_fills` query above and
the daily missed-copy reconciliation for definitive counts.

## Deploy a merged change

| Changed | Goes to | Procedure |
|---|---|---|
| crates that `pe-service` uses (`platform/`, `venues/`, `strategies/copy-trade/crates/`) | trading server | `strategies/copy-trade/docs/service-runbook.md`, "Deploy a release" |
| `smoke-test/service.toml` and other settings | trading server, Supabase | `strategies/copy-trade/docs/service-runbook.md`, "Change a setting"; needs the owner's words |
| the website's code in `site/` | trading server | `site/deploy/README.md` |
| `strategies/copy-trade/deploy/systemd/`, and the unit, launcher and nginx file in `site/deploy/` | the host's installed copy | the README beside the file |
| `strategies/copy-trade/crates/bootstrap` and what it uses, the ranking scripts | Forge | `strategies/copy-trade/docs/ranking-runbook.md`, "Install a release between cycles" |
| `strategies/copy-trade/monitoring/pe_watchdog.py`, `strategies/copy-trade/monitoring/missed_copy_check.py` | merlin | `strategies/copy-trade/docs/service-runbook.md`, "Watchdog and daily missed-copy check on merlin" |
| `strategies/copy-trade/db/supabase_*.sql`, `strategies/copy-trade/db/migrate_*.sql` | Supabase: what the new program needs before it is deployed, what only the old one used after it | the header of the file; needs the owner's words if it changes or deletes rows |
| tests, documents, CI, `research/` | nowhere | |

1. Say on the issue, or on the pull request if there is none, what you are about to install and where. If another
   agent is deploying, wait.
2. Work out which watchdog messages your step will cause, and when they clear. Tell the owner **before**
   you start.
3. Follow the procedure one step at a time, and look at the result of each. After an interruption, read what
   the first run left behind (its log, the state of the service) before you run it again. Never copy over a file
   that is running; copy beside it, compare checksums, then `mv -T`.
4. Prove three things in production: the installed version is yours, the program is healthy, and the
   change does what the plan promised. Compare with the numbers from before.
5. If something goes wrong, keep the evidence and don't experiment on the running system. Correct the
   release or undo it the way the runbook says, and tell the owner at once. A trading service that a failed
   deployment left stopped comes back this way without waiting for the owner's answer.

## Handle an alert

1. Check whether it is still true.
2. Read the log around the first occurrence and find the cause. A planned step of another agent counts:
   read the newest comments on the open issues.
3. Tell the owner in plain words: what happened, whether copying or ranking suffered, what you do now.
4. Fix the cause with `dev-cycle`. An alert that was wrong is a defect in the watchdog; fix that too.

## Be careful

- **Forge**: a ranking cycle takes many hours, and memory is short. While one runs, start nothing that
  needs more than a few hundred megabytes, and never stop the unit to save time. Act between cycles.
- **Trading server**: large reads and copies delay trades. Keep them small.
- **Database**: one short query at a time. Never hold a transaction open.
- **Secrets**: never print `.env`, a database address, a key or a header that holds one.
- **Processes**: end only what you started, by its recorded id.
