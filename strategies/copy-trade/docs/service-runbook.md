# Running pe-service

> **Copy trading is intentionally stopped.** Inactivity is expected. Do not deploy, start, restore or
> resume these components without explicit owner authorization (`AGENTS.md`).

## What runs where
When active on the trading server, `pe-service.service` polls Polymarket, runs optional WebSocket readers,
keeps the paper book and sends orders for armed accounts. Supabase holds paper trades and balances. SQLite
records decisions. Nginx serves the [site](../../../site/deploy/README.md) over HTTPS on port 3000 and
proxies to `127.0.0.1:3001` (`pe-site`). [Forge ranks wallets](ranking-runbook.md).
The [canary](canary-runbook.md) runs separately. Keep a private Bash session on the server.
```bash
ssh -i ~/.ssh/id_personal sean@82.22.32.225
```
As `sean` check the unit, ports and grants.
```bash
cd /home/sean/prediction-markets
systemctl show pe-service -p FragmentPath -p DropInPaths -p WorkingDirectory -p EnvironmentFiles \
  -p ActiveState -p UnitFileState -p MainPID -p InvocationID -p ExecMainStartTimestamp -p NRestarts \
  -p Restart -p RestartUSec -p KillSignal -p RestartPreventExitStatus -p WantedBy
ss -ltn '( sport = :8080 or sport = :3000 or sport = :3001 )'
sudo -n -l
```
Expect active, enabled, a positive `MainPID` and this directory. Check all three ports. The unit runs
`target/release/pe-service` with `smoke-test/service.toml` and `.env`. Check `Restart=on-failure`,
`RestartUSec=10s`, `KillSignal=2` (SIGINT), 78 in `RestartPreventExitStatus` and `WantedBy=multi-user.target`
while enabled. Use `FragmentPath` and `DropInPaths` to locate the unit files.
`strategies/copy-trade/deploy/vps_grant_pe_service_sudo.sh` grants passwordless `sudo -n systemctl daemon-reload` and
`systemctl` verbs `start`, `stop`, `restart`, `reload`, `reload-or-restart`, `try-restart`, `kill`,
`reset-failed`, `enable` and `disable` on `pe-service`, `pe-site` and `pe-service-live-canary`.
Resolve missing grants or unit discrepancies with the owner before changes.

Activation sets paths for each generation of paper history. Read only these paths. Never source `.env`.
```bash
pe_path() {
  local value
  value=$(sed -n "s/^$1=//p" .env | tail -n 1 | tr -d '"')
  test -n "$value" && realpath -e -- "$value"
}
status=$(pe_path PE_STATUS_PATH) && db=$(pe_path PE_PAPER_STATE_DB_PATH) &&
  src=$(pe_path PE_SOURCE_EVENT_LOG_PATH) && printf '%s\n' "$status" "$db" "$src"
jq '{state,generation_dir}' ~/pe-activation.json
jq '{state,paths}' ~/pe-financial-era.json
pid=$(systemctl show pe-service -p MainPID --value)
[[ $pid =~ ^[1-9][0-9]*$ ]] &&
  grep -zE '^PE_(STATUS|PAPER_STATE_DB|SOURCE_EVENT_LOG)_PATH=' "/proc/$pid/environ" | tr '\0' '\n'
```
Expect `status.json`, `paper_state.db` and `source_events.log` under `gen/`. For a routine deployment,
require both manifests to say `verified`. Match the paths to the process and manifests. Stop on a mismatch.

## Is it healthy?
Check `PE_BIND` or `bind` if port 8080 fails (`default_bind` in `strategies/copy-trade/crates/service/src/config.rs`).
```bash
curl -sS --max-time 10 -w '\nHTTP %{http_code}\n' http://localhost:8080/health/ready
jq '{updated_at,uptime_secs,revision,status_error:.status_error.kind,disk_low,
     tasks:[.tasks[] | {name,class,state,failure:.failure.kind}],source_health,
     authoritative,open_positions,fills_total,settled_total,last_event_seq,watchlist_size,
     watchlist_target_size,effective_count:(.live_wallets | if . then length else null end)}' "$status"
journalctl -u pe-service -n 50 --no-pager -o cat | jq -Rc 'fromjson? | {ts:.timestamp,level:.level,target:.target,msg:.message}'
```
`/health/live` only answers `ok`. Readiness returns HTTP 200 with `ready=true` or 503 with `ready=false`
and an `issues` list. Both carry `live_control_contract=owner_requested_mode_v1`.

| Issue | Meaning and first check |
|---|---|
| `polymarket_source_stale` | No recent admitted trade or completed poll round that reconciled a wallet. |
| `polygon_source_dead`, `polygon_source_stale` | Dead or silent Polygon feed. Normally disabled. |
| `event_log_not_writable` | Check source log writes and live processing errors in the journal. |
| `live_journal_durability_uncertain` | Live processing reports a failure. Preserve the order journal. |
| `configuration_generation_pending` | The watchlist capacity change awaits publication. Check the worker. |
| `critical_task_failed` | A required task failed. Find its name and first error in the journal. |
| `coordinated_shutdown` | The service is draining. Check the signal or task failure that started it. |
| `activity_ws_sink_poisoned` | The shared source log failed to append. Check reopen attempts and disk. |
| `activity_ws_unavailable` | No live reader or the shared writer failed. Check polling. |
| `activity_ws_redundancy_degraded` | One live reader remains. Check reconnects and row counts. |
| `copy_admission_blocked` | WebSocket delivery and polling are both unhealthy. New copy work waits. |

Live readers need recent accepted rows on this connection, judged per reader against
`ACTIVITY_WS_NORMALIZED_ACTIVITY_TIMEOUT_SECS`. Compare reconnects and `normalized_activity_rows_total`.
Check overall source freshness, `poll_last_round_age_secs` and `poll_error_streak` against
`FRESHNESS_WINDOW_SECS`, `poll_round_stale_secs` and `POLL_UNHEALTHY_ERROR_STREAK` in
`strategies/copy-trade/crates/service/src/health.rs`. Polling can cover outages. Poll-only mode omits
`source_health`.

Require `authoritative=true` and running critical tasks. Check the journal for `orchestrator` paper write
failures. Preserve pending decisions. Compare `watchlist_size` only with a positive `watchlist_target_size`.
Zero means uncapped. Slots can stay empty. `live_wallets` excludes blocked wallets. Missing means unknown.
With readers, `copy_latency_budget_secs` limits both feeds. See [copy rules](strategy.md).
Expect `updated_at` and uptime to advance. Zero `status_interval_secs` leaves only a shutdown write.
With `status_error`, cash, positions, fills, settlements, anchor age and `last_event_seq` can be stale.
Fix the SQLite read first. `disk_low` warns independently of readiness.

## Deploy a release
[AGENTS.md](../../../AGENTS.md#production) says what needs the owner's words — while copy trading is switched
off, do not deploy or start `pe-service` without explicit owner authorization. Keep evidence private. Look at
the [account modes](#live-trading) first: a pending request can take effect at any successful account poll,
also right after the start.

Require [readiness](#is-it-healthy), at least two live activity readers and status updates well under two minutes
apart. Apply approved settings before the deployment. The script asks `localhost:8080/health/ready` and expects
three activity readers. It changes the program only, never settings or data. It brings its own helpers: the
`scripts/` in the server's checkout are old.

On the development machine, from a clean checkout of main with `CARGO_TARGET_DIR=/mnt/data/cargo-target/<worktree>`:
```bash
export CARGO_TARGET_DIR=/mnt/data/cargo-target/<worktree>
cargo build --locked --release -p pe-service &&
  bash strategies/copy-trade/deploy/release_pe_service.sh "$CARGO_TARGET_DIR/release/pe-service"
```
The launcher reads the revision from the build and requires it on main. It refuses a build that does not contain
the installed one, unless you add `--back`. It makes a folder on the server, `~/pe-deploy/<UTC time>-<revision>/`,
puts the build and the scripts there, starts `deploy_pe_service.sh` detached and follows its `log`, whose path it
prints. Expect `DEPLOY_DONE` and `EXIT=0`. With `--check` instead, also for an older build but not for the installed
one, it ends at `CHECK_DONE`, before the checkpoint preparation, and leaves the service alone. The preparation and
everything after it can still refuse the build.

After a disconnect read that log on the server. Wait for `EXIT`, or prove that the script ended.
```bash
tail -n 30 '<printed path>'
readlink ~/pe-deploy/unfinished
```
`unfinished` links to the folder that holds the state of a deployment which has begun to stop the service and has
not ended. While it exists, the next launch, of whatever build, takes that deployment over: it copies the receipts,
moves the link to its own folder and goes on from what is installed and running. Without it the installed program
must be the running one, active and enabled.

The server script holds `~/.pe-deploy.lock` through verification.
1. Preflight checks the staged build, unit policy and settings. It keeps `unit.preflight`, `config.sha` and
   `status.preflight.json`. While the old build serves, the new one checks open decisions and publishes
   a source checkpoint. Require zero in `checkpoint-prepare.exit` and keep `checkpoint-receipt.txt`. A launch that
   takes over a stopped service skips this: the newest `~/pe-deploy/2*/checkpoint-receipt.txt` counts, and it is not
   about the new build.
2. The process census matches paths, hashes and arguments. Only the unit PID may match while serving.
   It can miss unknown writers. See `census.*.jsonl` and `census.*.stderr`.
3. It saves `status.before.json`, keeps the old build as `target/release/pe-service.bak-<old-sha12>` and its path in
   `replaces`, sets `unfinished`, records `stop.t0` and disables and stops the unit. Inactivity, zero PID, process
   exit and a clear census precede the swap.
4. It checks installed identity, settings, policy and census, records `start.t2` and the attempt, enables
   and starts. It checks `unit.after`, invocation, running bytes, arguments, directory and environment.
5. Two consecutive status and readiness samples must show the revision, equal applied hashes, running
   critical tasks, readiness, healthy writer, open admission and three readers with at least two live.
   Two readers must advance. It checks for changed source size or modification time, a stable sampled
   restart count and no matching errors in `journal.boot.txt`. It rechecks ownership and invocation, then
   removes `unfinished`.

### When the script stops
**Tell the owner at once.** If readiness or the readers fail to the last sample, or only that sample passes,
the script tries to disable and stop the service. Other failures can leave it running. Check the unit and
health yourself. Report folder, revision, failure, exit, active and enabled states, impact on copying and
next action. Keep evidence. If the service is down, leave it stopped during diagnosis.

| Exit | Find STOP in `log` |
|---|---|
| 1 | Lock, paths, staged build, receipts, unit policy, preparation, backup, or a state it does not accept. |
| 10–12, 130 | Check grants, disable, stop, signals and surviving processes. |
| 21 | Identify writers. Census exit 2 means unreadable, 3 means matches. |
| 22, 23, 27–29, 32 | Check swap, sync, enablement, startup, running hash, invocation and ownership. |
| 30, 31 | Check settings, missing baselines and revision timeout. Never invent baselines. |
| 33–35 | Check `status.pub<N>.json`, `ready.pub<N>.json`, source progress, restarts and journal. |
| 36–39 | Check storage, the unresolved start, changes of ownership and recovery entries. |

Compare what is installed with what runs.
```bash
target/release/pe-service --version
"/proc/$(systemctl show pe-service -p MainPID --value)/exe" --version
```
Without `unfinished` this deployment stopped nothing, or its last check had passed. Fix the cause, launch again.

With it, the script takes a stopped service for its own stop: if `log` lacks `guarded stop old done`, read the
unit's journal first. Before starting, the script writes `attempt.t0us` and `recovery-required` into the folder.
Success clears only its own entry. A failed enable can retire both after a proven stop. While one of them exists,
the script installs and starts nothing, but systemd and people still can: never start the service by hand to get
past them. After the script exits, take the [lock](#when-it-stops-or-does-not-start), establish from the journal
how the start ended and complete the recovery, including that of an exit 78. Only then archive `attempt.t0us`,
remove `recovery-required`, both in the folder that `unfinished` names, and unlock.

Then launch: the same build to go on, a build with a fix, or [the older one](#undo-a-deployment). Automatic
recovery applies only when an authorized deployment interrupted a previously running service (while copy
trading is switched off, never start or recover `pe-service` without explicit owner authorization); if it
runs, a launch is another restart. If the script stopped because of error lines in the boot journal, the
same build fails on the same lines again. If you judge them harmless, resolve the start and leave it at
that: the next deployment takes over.

### After DEPLOY_DONE
```bash
inv=$(systemctl show pe-service -p InvocationID --value)
journalctl "_SYSTEMD_INVOCATION_ID=$inv" -o cat --no-pager \
  --grep='source checkpoint|open decision continuations|service_config|pe-service listening' |
  jq -Rc 'fromjson? | {ts:.timestamp,level:.level,msg:.message,checkpoint_used:.checkpoint_used,prefix_verification:.prefix_verification,live_wallets:.live_wallets}'
jq -e '.retention_fence == true and .active == false' "$src.boot-checkpoint.invalidation"
```
Never dump raw journal lines or truncated substrings (which can include `live_wallet_list` or settings); select
only safe top-level flattened JSON event fields and counts (excluding `live_wallet_list`).
Require `open decision continuations validated`, `source checkpoint verification completed`,
`source checkpoint published` and a true fence check. For `deferred` expect `checkpoint_used=true` and
`source checkpoint prefix verified` after listening. Explain `full_walk`. Hourly updates can replace the
receipt. Check actual sequence progress, health, restarts and account modes. Explain cash, fills, positions
and membership changes since `status.before.json`. Report folder, revision, exceptions and time to first
observed readiness or unknown. The script times revision publication.

## Change a setting
With approval edit existing Supabase `service_config` rows in `/admin`. Each Save writes one row. Before
changing the economic hash, confirm the owner accepts permanently sealing any open qualification for
insufficient evidence. Even an intermediate edit can seal it before `active_watchlist_size` takes effect.
Of `HOT_CONFIG_KEYS` in `strategies/copy-trade/crates/service/src/runtime_config.rs` only `kelly_fraction_override` is optional.
Boot requires a valid set. Polls keep the last good set on failure. `risk_halt_release_hash` is separate.
```bash
jq '{applied_config_hash,applied:.runtime_config.applied_hash,rejected:(.runtime_config.rejected != null),
     watchlist_target_size,pending:(.watchlist_projection.pending != null),
     error:.watchlist_projection.last_error.kind}' "$status"
```
Compare across `CONFIG_POLL_INTERVAL_SECS` in `strategies/copy-trade/crates/service/src/config_poller.rs`. Expect equal hashes,
no rejection, pending change or watchlist error. The hashes share one snapshot. Check the journal for
`service_config poll failed` or `service_config poll timed out`. Verify cap, mode and sizing privately.

Turning off `polymarket_activity_ws_enabled` also removes the age check for polls. First publish a ranking for
slower copies: with approval add `LATENCY_SHIFT_SECS=20` to `.env` in the checkout of the
[ranking on Forge](ranking-runbook.md), between two cycles with no pointer left, and let
the next cycle publish. Require `latency_shift_secs=20` on the newest Supabase `ranking_batches` row. Match its
`batch_id` to `applied_batch_id` in the service's `maintenance admission budget completed` journal entry. Keep that
line while polling alone. The release script needs readers.

Edit startup settings in `smoke-test/service.toml` or overriding `PE_*` values in `.env` (`load` in
`strategies/copy-trade/crates/service/src/config.rs`). Verify a new invocation, effect and health after the authorized restart.
Keep `bankroll_usd` at the era baseline. A financial era needs effective Supabase authoritative mode,
a URL and service-role access. The activation driver needs `PE_SUPABASE_SECRET_KEY` in the target environment.

## Undo a deployment
Launch the build that served before with `--back`. The server keeps it. While the deployment is unfinished,
`cat ~/pe-deploy/unfinished/replaces` names the file; afterwards the same receipt in the folder of that deployment
does. Copy the file to the development machine instead of building the commit again, so that you install what ran
before. Never use `strategies/copy-trade/deploy/rollback_generation.sh` here. It restores data and settings too.
Test the older build with today's checkout first.
```bash
prior='<absolute-path-to-older-build>'
PE_ROLLBACK_SERVICE_BINARY="$prior" cargo nextest run -p pe-service --all-features \
  --test scenario_source_log_boot previous_binary --no-capture
```
Require the invalidation cases (absent, inactive, active, unreadable) and runtime tail anchor test to pass
without `SKIP`. Verify the older build can read all newer records, including decisions, continuations,
membership, successive financial starts, retained sources and any live credits (`CollateralCredited`). Check
the live files on the server before each attempt.
```bash
sqlite3 -readonly "$db" "SELECT EXISTS(SELECT 1 FROM meta WHERE key='scope_drop_boundary_unix');"
journal=$(jq -er '.paths.live_journal' ~/pe-financial-era.json) &&
  stat -c %s "$journal" && od -An -tx1 -N5 "$journal"
```
A 1 requires scope drop and anomaly support. A 0 clears only that check. Without live record support
require only the header (5 bytes, `45 44 47 45 01`, `HEADER_LEN` in `platform/event-log/src/frame.rs`).
If checks fail or writes before the stop could break compatibility, keep state and deploy a build with a fix.
Otherwise:
```bash
printf '%s  %s\n' '<tested-sha256>' "$prior" | sha256sum -c - &&
  bash strategies/copy-trade/deploy/release_pe_service.sh "$prior" --back
```
Expect `OK`, `DEPLOY_DONE` and `EXIT=0`. Run the usual checks above.

## When it stops or does not start
```bash
systemctl show pe-service -p Result -p ExecMainCode -p ExecMainStatus -p NRestarts -p MainPID
journalctl -u pe-service --no-pager -n 100 -o cat | jq -Rc 'fromjson? | {ts:.timestamp,level:.level,target:.target,msg:.message}'
df -h -- "$db" "$src"
```
Find the first error. Check space against `DISK_FREE_FLOOR_BYTES` in `strategies/copy-trade/crates/service/src/disk_monitor.rs`.
SIGINT requests a drain. Even on exit 0 check the shutdown journal and final status. Exit 1 can mean boot
refusal, critical task failure or drain timeout. Exit 70 means a final wait expired or a checkpoint task
failed to join. Authoritative mode refuses `--rebuild-state`. Local logs cannot prove what Supabase accepted.
**Exit 78 blocks automatic restart.** Checkpoint invalidation or fencing failed. Record the exit. Fix storage.

For recovery or capture use the three required helper scripts (`deploy_pe_service.sh`,
`pe_service_census.sh`, `generation_common.sh`) from the newest complete upload, verifying all three exact
entries in `SHA256SUMS` strictly without `--ignore-missing` (excluding only the intentionally removed staged
`pe-service` binary). Abort before taking the lock or defining helpers if any check fails.
```bash
helpers=$(dirname "$(ls ~/pe-deploy/2*/SHA256SUMS | tail -n 1)") &&
  ( cd "$helpers" || exit 1
    for f in deploy_pe_service.sh pe_service_census.sh generation_common.sh; do
      test -f "$f" && grep -qE "^[0-9a-f]{64}  ${f%.sh}[.]sh\$" SHA256SUMS || exit 1
    done
    grep -vE '^[0-9a-f]{64}  pe-service$' SHA256SUMS | sha256sum -c - || exit 1 ) &&
  exec 9< ~/.pe-deploy.lock && flock -n 9 &&
  pe_owner() ( source "$helpers/generation_common.sh" && verify_installed_unit_owner ) &&
  pe_census() {
    bash "$helpers/pe_service_census.sh" --config smoke-test/service.toml --cwd-root "$PWD" \
      --binary-glob 'target/release/pe-service*' --binary-glob "$HOME/pe-deploy/*/pe-service" "$@" >/dev/null
  }
```
Before an authorized stop let the running build prepare its checkpoint, and require exit zero and
`source checkpoint published`. Then stop. Only the unit process may match before.
```bash
target/release/pe-service --prepare-source-checkpoint --paper-state "$db"
```
```bash
pid=$(systemctl show pe-service -p MainPID --value) &&
  if [[ $pid == 0 ]]; then pe_census; else pe_owner && pe_census --allow "$pid"; fi &&
  sudo -n systemctl disable pe-service && sudo -n systemctl stop pe-service &&
  systemctl show pe-service -p ActiveState -p UnitFileState -p MainPID &&
  [[ $pid == 0 || ! -e /proc/$pid ]] && pe_census
```
Require inactive, disabled, zero main PID, no matches and exit zero. If the unit says `failed`, note
`ExecMainStatus`, then run `sudo -n systemctl reset-failed pe-service`. Check the drain. After a disconnect take
the lock again. If the unit is already disabled and the same PID still runs, `pe_owner` refuses: run
`pe_census --allow "$pid"` and continue with the stop. For capture return to the reset steps. For exit 78 use the
compatible installed build. It finds the log in the migration record.
```bash
target/release/pe-service --recover-source-checkpoint --paper-state "$db" &&
  target/release/pe-service --prepare-source-checkpoint --paper-state "$db"
```
Expect `source checkpoint recovery` then `source checkpoint published` and exit zero. Recovery syncs active
invalidation. After preparation require `active=false` and, if retention exists, `retention_fence=true`.
Always require the fence after boot. Match retained `retention_epoch` to `.retention`'s `authority.epoch`.
Stay stopped on failure. Record recovery. Only when copy trading is active (never while switched off without
explicit owner authorization), for capture or standalone recovery restart under lock.
```bash
pe_census && sudo -n systemctl enable pe-service && sudo -n systemctl start pe-service && pe_owner
```
Require exit zero and health. For deployment skip that start. Unlock before relaunching. Expect silence.
```bash
exec 9<&-
```
Never hand-delete state, migration records, logs, `.retention`, `.feed/`, `.boot-checkpoint` or its
`.receipts`, `.lock` and `.invalidation` files. For damaged retained records, receipts or tail stay stopped.
Restore only a coherent capture checked against current financial and migration records.

## Reset the paper P&L
Keep membership, first buys, decisions, anchors, fences and logs. Get the owner's explicit consent to
the capture stop and fresh bankroll. Match effective `bankroll_usd`. Stay well away from midnight UTC.
Retries keep `start_unix`. At the next midnight risk needs a new portfolio value instead of starting cash.
If the stop spans midnight, `MarkMissing` blocks copies until the poller records that value.

Before capture and activation require a sealed qualification, shared authoritative `paper` mode,
activity readers, periodic status and fresh controls. Keep both modes off on every account and economic
settings fixed through verification. Require a header-only live journal and no `dispatch_seeds` rows,
even finalized ones. Rule out open decisions, unmatched financial writes, risk halts and feed incidents.

Rehearse on the development machine, where no `pe-service` runs. The harness starts private databases and
units there with new local keys. `--target-environment` is the reviewed production `.env` itself, secrets
included, because the driver later compares its hash. Keep it with mode 600 in a folder with mode 700 and
delete it after the reset. Treat all rehearsal-generated environment files and derived copies as sensitive
too (for example, `PE_POLYGON_RECEIPT_RPC_URL` is preserved when supplied): keep the rehearsal run tree
mode 700, never print those files, and delete them cleanly once the reset concludes. The run directory must
not exist yet and must lie outside the capture.

Use the server's [locked stop](#when-it-stops-or-does-not-start). While stopped under lock capture
verified `pe-activation.json` and `pe-financial-era.json`. Save the latter's SHA-256 as the predecessor hash.
- In `state/` make sparse copies of checkpointed `paper_state.db` without side files, `paper.log`,
  `source_events.log` and `live_journal.log`. Include retention authority, receipts, pins, committed feed,
  checkpoint and invalidation files and history inputs.
- In one short read-only repeatable-read transaction export exact columns to `authority/<table>.csv`
  with headers. Include `paper_fills`, `settled_markets`, `paper_positions`, `paper_bankroll`,
  `fill_market_snapshots`, their archives, all raw `service_config`, `accounts`, `service_watchlist`,
  `service_runtime`, `ranking_batches`, `ranking_entries`, `ranking_scope_drops` and
  `ranking_neg_risk_group_spans`. Never export `account_credentials`.
- Include the installed binary, `service.toml`, secret-free `.env` template and unit policy JSON with
  numeric `KillSignal` and `TimeoutStopSec`. In `capture.json` set `kind` to `successor-capture-v1` and
  `quiesced` to true. Record path, endpoint and key changes in `environment_transformations` without secrets.
  Set `old_tuple` fields `binary_sha256`, `config_sha256`, `environment_sha256` (original),
  `environment_template_sha256` and `unit_policy_sha256`. Verify `copied.sha256` lists every file except
  itself by relative path. No links. Keep the capture intact. Never reuse a partial capture.

Even on export failure use the restart and unlock above (when authorized). Verify ownership and health. Record
downtime. Work in a checkout of the reviewed commit. Leave the activity readers on: they connect to the real
feed. For the venue's HTTP services start a stand-in in a second shell that returns the empty paginated
envelope for `/v2/activity` and `/v2/positions` (stripping query strings) and `[]` for endpoints accepting
arrays, with exact `Content-Length`, so that the rehearsal uses none of our quota.
```bash
python3 -c 'import http.server as h, urllib.parse as u
V2_EMPTY = b"{\"data\":[],\"pagination\":{\"limit\":1000,\"offset\":0,\"has_more\":false,\"next_cursor\":null}}"
class S(h.BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def do_GET(self):
        path = u.urlsplit(self.path).path
        body = V2_EMPTY if path in ("/v2/activity", "/v2/positions") else b"[]"
        self.send_response(200); self.send_header("Content-Type", "application/json"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
h.ThreadingHTTPServer(("127.0.0.1", 28009), S).serve_forever()'
```
```bash
bash strategies/copy-trade/deploy/rehearsal_successor.sh --capture '<capture>' --run-root '<new-path>' \
  --old-binary '<captured-build>' --old-config '<captured-TOML>' --old-environment '<template>' \
  --old-unit-policy '<policy-JSON>' --target-binary '<build>' --target-config '<TOML>' \
  --target-environment '<target-env>' --fresh-bankroll '<amount>' --venue-url http://127.0.0.1:28009
```
Require `SUCCESSOR_REHEARSAL_PASS` for forward, rollback and fresh attempt. Keep logs. After interruption
check private units and containers stopped before retrying in a new directory. Verify unchanged boot
membership and no new seal in the forward journal. Have the owner accept PASS and timings and authorize the
reset and stop. Stage the same tree and targets on the server. Verify
revision, BLAKE3 and file hashes. Keep `evidence.json` and `result.json` at the recorded paths. Privately
export `SUPABASE_DB_URL`. Run in that tree with the lock free. Save the exact arguments and absolute paths.
```bash
bash strategies/copy-trade/db/paper_reset/activate_financial_era.sh --successor-of '<predecessor-sha256>' \
  --target-binary '<build>' --target-config '<TOML>' --target-environment '<target-env>' \
  --paper-log '<paper-log>' --source-log "$src" --live-journal '<live-journal>' --paper-state "$db" \
  --fresh-bankroll '<amount>' --rehearsal-evidence '<path-to-evidence.json>'
```
The driver locks, stops and backs up in `prepared`. In `guarded` it archives and resets. The archived
bankroll proves the Supabase commit. A complete `QualificationStarted` forces forward recovery even if
the manifest lags. Before that, add `--rollback-before-start` to restore. Keep it throughout `rolling_back`.
After interruption check the exit and journal, resolve any `recovery-required` and repeat the same command.
One exception: an interrupted rollback is complete once `~/pe-financial-era.json` has the predecessor hash again
and `~/pe-financial-era.<activation id>.rolled_back.json` exists. Do not repeat it: without its flag the command
begins another reset. At `started` wait for fresh status and readiness. Repeat even after exit zero. Require
`verified` and only new paper trades on the site. The rehearsal ends before the first hourly retention check, so
read it here: `skip_reason` in the `source retention` journal line must not be `unsealed_start`. Never edit the
manifest or truncate logs.

## Live trading
Check `/admin/accounts`. The owner sets `requested_live_mode` to `off` or `live_tiny`. The service updates
`effective_live_mode`, which can happen at any successful account poll. Both at `live_tiny` means armed regardless
of `enabled`, credentials or shared mode. Orders face separate checks. Stale controls block new work.
Recovery and redemption can continue.
Keep both modes off through all checks. The owner authorizes funding, approvals and arming separately.
Use a polymarket.com Deposit Wallet deployed on or after 2026-05-04 with 1,000 pUSD and no positions.
Keep that balance and empty inventory for first use. From this wallet approve pUSD for all four spenders.
- Standard exchange `0xE111180000d2663C0091e4f400237545B87B996B`
- Negative risk exchange `0xe2222d279d744050d28e00520010520000310F59`
- Negative risk adapter `0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296`
- ExchangeV3 `0xe3333700cA9d93003F00f0F71f8515005F6c00Aa`

On Conditional Tokens grant and verify `isApprovedForAll` for both collateral adapters,
`0xAdA100Db00Ca00073811820692005400218FcE1f` and `0xadA2005600Dec949baf300f4C6120000bDB6eAab`.
On PositionManager approve Router `0x12121212006e4CD160D18e3f00711DA5c3372600`. Check `isApprovedForAll`
for Router and AutoRedeemer. Require true and false respectively.
Read pUSD `balanceOf` and each `allowance` on chain. Use L2 authentication to refresh and read the
[order book](../../../docs/sources.md) cache the service checks before orders.
```http
GET /balance-allowance/update?asset_type=COLLATERAL&signature_type=3
GET /balance-allowance?asset_type=COLLATERAL&signature_type=3
```
Require success, equal balances and allowances covering the full balance for every spender on both reads.
Save both as `{"balance":"…","allowances":{"<spender>":"…"}}` in decimal integers in smallest units.
Create a Relayer key for the signer of `private_key`. Privately send the `RELAYER_API_KEY` and
`RELAYER_API_KEY_ADDRESS` headers to the Relayer.
```http
GET /v1/account/transactions/params?address=<signer>&type=WALLET
```
Require a nonce and the signer's address. Even a wrong key can return HTTP 200.

Match site `PE_AGE_RECIPIENT` to the service's loaded `pe-age-identity`. The owner uses **Seal & rotate**
with a key ID and one bundle of `private_key`, `deposit_wallet`, `api_key`, `api_secret`, `api_passphrase`
and `relayer_api_key`. Never put plaintext in files, Supabase, logs or shell history. In Supabase
`accounts` check `custody_wallet_kind` is null or `deposit_wallet` and `custody_wallet_address` is null
or matches that wallet. A mismatch can block redemption. Verify applied `runtime_config.sizing_mode`
is `cash_fraction:<approved fraction>` and leave account **Sizing mode** unset to inherit it.

With both modes off, verify on the running revision that redemption recovery works and that no order preparation
is pending. On the server set `running_revision` to that revision and `verified_808_revision` to the one you
verified both on. Require a match. Set `requested_mode`, `effective_mode`, `router_operator` and
`autoredeemer_operator` from the checks above. Set `onchain_readback` and `l2_readback` to the balance
file paths in that order. From the server use `PE_POLYGON_RECEIPT_RPC_URL` or `polygon_receipt_rpc_url`.
Set `chain_readback` and `receipt_readback` to JSON paths for `eth_chainId` and `eth_getTransactionReceipt`.
Set `receipt_tx_hash` to the requested hash. Save `eth_getBlockByNumber` responses for `finalized` and the
receipt height at `finalized_readback` and `canonical_readback`. Require a finalized success on Polygon.
Copy reviewed `strategies/copy-trade/deploy/live_checks.sh` to `~/live_checks.sh` on the server. Verify its hash.
Run there. It trusts your inputs. Require exit zero and stay off on any failure.
```bash
source "$HOME/live_checks.sh" && d3_v2_prearm
```
Require `live.control_available=true`, rising `fetched_at_unix`, `stale=false` and matching bundle metadata.
Require `credential_binding_ready=true` too. It checks metadata only. The owner requests `live_tiny`.
Use **Request mode** to arm or request `off`. Check both modes in `live.accounts` and `mode_requested` in
`account_events`. Expect `mode_effective` only on an effective change. After arming, even when off, never
change the bundle, service identity or site recipient, or manually trade, deposit or withdraw.

## Watchdog and daily missed-copy check on merlin
On merlin record IDs and which jobs show `[paused]`. Resume only what you pause.
```bash
export PATH=$HOME/.local/bin:$PATH
hermes cron list
```
Expect one job every minute and daily `pe-watchdog-copies` with Telegram delivery. Both use
`~/.config/pe-watchdog/watchdog.env`. `strategies/copy-trade/monitoring/pe_watchdog.py` checks Forge's `pe-rank-loop-15m5m`,
server units, journals, readiness, venue connections and ranking delays. It recognizes journal lines by their
message and fields, so change those in the program and here together. It waits `FEED_QUIET_WINDOW`
for reader loss alone. Other readiness failures alert on the second consecutive check. After a pause a run
groups the events since then in one message, at most `JOURNAL_LIMIT` journal entries for each host, so catching up
can take several runs. A dry run does not move on. Some events are shown with the current time.

`AUDIT_SLOT` in `strategies/copy-trade/monitoring/missed_copy_check.py` selects the day before the latest Chicago slot. The audit
checks first public buys on 15-minute markets against paper fills and decisions with extra lookback history
controlled by `LOOK_BACK_SECONDS`. Check earlier buys and fences for misses. Reports live in
`~/.local/state/pe-watchdog/missed-copies/<day>.md`. Misses (`NOT CLEAN`) and incomplete evidence
(`UNVERIFIED`) alert even on exit zero. Gaps alert from the latest earlier report or configured first day.

For a new daily job install the reviewed script in `~/.hermes/scripts/`. Tell the owner before testing.
Use three temporary direct Telegram jobs. Confirm delivery of a labeled test over 4,096 characters
from `format_alert` and a failure notice for nonzero exit. For empty output expect success and no
message. Remove the test jobs and scripts. Create the daily job only if absent.
```bash
hermes cron create "7 8 * * *" --name pe-watchdog-copies --script missed_copy_check.py \
  --no-agent --deliver telegram --timezone America/Chicago --catch-up on
hermes cron list
```
Expect one 08:07 Chicago job. Check its first report. For a requested minute job test expect a TEST line
in Telegram on the next run.
```bash
touch ~/.config/pe-watchdog/send-test-alert
```
Stage updates outside `~/.hermes/scripts/`. Pause only an active job. Confirm pause and wait for no matches.
```bash
job='<job-id>' file='<script-filename>' was_paused='<yes-or-no>'
target="$HOME/.hermes/scripts/$file"
if [[ $was_paused == no ]]; then hermes cron pause "$job"; fi
pgrep -af "[.]hermes/scripts/$file"
```
Only for the minute job, require true below. If false, restore the pause state and defer the update.
```bash
jq -e '.not_ready == 0 and .open == {}' ~/.local/state/pe-watchdog/state.json &&
  touch ~/.config/pe-watchdog/reset-health-episode
```
Keep the backup path and pause state on retry. Check hashes after interruption. Require `OK` before rename.
```bash
backup="$target.bak-$(sha256sum "$target" | cut -c1-12)"
cp -p "$target" "$backup" && install -m 700 '<staged-file>' "$target.new" &&
  printf '%s  %s\n' '<merged-sha256>' "$target.new" | sha256sum -c - && mv -T "$target.new" "$target"
```
Use the job's Python. Dry runs show new messages without saving state. Silence cannot prove health.
Use report mode to investigate gaps without saving. For this check choose a known clean day wholly in
the current era with intact evidence. The daily job needs `libzstd.so.1`.
```bash
if [[ $file == pe_watchdog.py ]]; then python3 "$target" --dry-run
else python3 "$target" --report --day '<YYYY-MM-DD>'; fi
```
Require exit zero and, for the daily job, a `CLEAN` heading. Resume only what you paused.
```bash
if [[ $was_paused == no ]]; then hermes cron resume "$job"; fi
```
On resumption check the next report or minute run's flag removal. Require a ranking batch read within
15 minutes for the minute job. Check `last_batch.usual_gap_h` and request logs if that value is unchanged.
On failure or timeout pause if needed and wait for no matches. Remove your reset flag. If the rename has not
happened, leave the installed script alone. Otherwise restore the backup, if it still has the hash in its name.
```bash
[[ $(sha256sum "$backup" | cut -c1-12) == "${backup##*-}" ]] &&
  cp -p "$backup" "$target.new" && cmp "$backup" "$target.new" && mv -T "$target.new" "$target"
```
Expect silent success. Restore the original pause state and verify it in the job list.

## Check log retention and network packet size
On Forge and the trading server inspect journal limits. Run the last command only on the trading server
after reboot or if new connections stall.
```bash
systemd-analyze cat-config systemd/journald.conf
journalctl --disk-usage
ip -o link show eth0
```
Expect `ForwardToSyslog=no`, `MaxRetentionSec=14day` and `MaxFileSec=1day` in
`/etc/systemd/journald.conf.d/50-pe-logs.conf`. Check for later overrides. Space limits can shorten retention.
Expect `mtu 1400`, the maximum packet size in bytes set in `/etc/netplan/99-zz-pe-mtu.yaml`.
Report discrepancies to the owner before making changes.
