# The ranking loop on Forge

> **Copy trading is intentionally stopped.** Inactivity is expected. Do not deploy, start, restore or
> resume these components without explicit owner authorization (`AGENTS.md`).

## What one cycle does
Forge publishes [wallet rankings](strategy.md) to Supabase.
[Service admission](service-runbook.md) decides whom to follow.
The supervisor resumes pending publication first. Otherwise it runs `strategies/copy-trade/ranking/rank_and_push.sh` without flags.

1. The wrapper reads `.env`, checks dependencies, locks the run and records versions and settings in
   `data/eval-results/cron-<UTC>`. Retries keep the cache mode and directory date. The window end and
   decay reference default to midnight UTC on that date. `DEFAULT_WINDOW_DAYS` in `strategies/copy-trade/ranking/ranker_decay.py`
   sets the length. Leave `WIN_START`, `WIN_END` and `AS_OF` unset or unchanged on retry.
2. `cache-stage-v2` copies the installed cache to a candidate (`.side.db`). It saves the baseline in
   `.side.stage.json` and paths in `cache_stage.json`. Parallel discovery needs schema two installed.
   With no side or prior file, `winner-discovery` can spool participants and Datadash lists during staging.
   A schema-one seed refuses parallel collection. Expect `cache-migrate-v2`, then ordinary discovery.
3. The wrapper applies the spool or runs discovery on the candidate. `activate-next` commits a batch.
   A saved batch skips discovery. `candidate-targets` checks coverage and selects a generation with
   fixed wallets and end time. Activity collection saves histories and per-wallet results (receipts).
   Meanwhile `market-scope` reads covered series from Gamma. The wrapper checks payouts and histories.
4. The wrapper exports entries and payouts and captures the candidate manifest. Pass one scores entries.
   It can write files even if capture or the second finalization fails. Pass two needs all three to
   succeed. It reprices delayed entries with fees and trades. The wrapper removes the positions file.
5. The publisher checks freshness, filters idle wallets and keeps all remaining survivors. It adds rows
   up to `TOP_N` in `strategies/copy-trade/ranking/rank_and_push.sh` and saves `ranking_publish_request.json`.
   `cache-activate` moves the installed file to `.displaced.db` and installs the verified candidate.
   The publisher calls `publish_ranking_batch_v2`. After verification, even on replay, it tries to delete
   Supabase batches and entries beyond the request's positive `keep_batches` limit. The wrapper writes
   `accepted_cycle_manifest.json`, clears matching pointers and retires eligible cache files.

## Where it runs
Forge and merlin are small ARM computers. The watchdog on merlin checks `pe-rank-loop-15m5m.service`.
Keep the unused unit stopped and disabled. Locks are independent. Allow only one publisher.
Use Bash as `pi` on Forge. Repeat setup in each shell. Use `suffix=''` for the other checkout.
Replace angle brackets with the indicated values. Stop on unexpected results and keep the evidence.
```bash
suffix=-15m5m; unit="pe-rank-loop$suffix.service"
export PE_FORGE_CHECKOUT="$HOME/prediction-markets$suffix"
cd "$PE_FORGE_CHECKOUT" || exit 1
results=data/eval-results boot=target/release/pe-bootstrap tool=strategies/copy-trade/ranking/rank_cycle_manifest.py
flag="$results/rank_and_push.loop"
rank_env() ( set -a; source ./.env || exit 1; set +a; (( $# )) && env "$@" )
py=$(rank_env bash -c 'printf %s "${PE_PYTHON:-}"') || exit 1
if [[ -z $py ]]; then py=.venv-analysis/bin/python3; [[ -x $py ]] || py=.venv/bin/python3; fi
[[ $py == /* ]] || py=$PWD/$py
query() { "$py" -c 'import sqlite3, sys
for row in sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True).execute(sys.argv[2]): '\
'print(*row, sep=" | ")' "$1" "$2"; }
forge_control() {
  local helper
  helper=$(git ls-files '*forge_pause.sh')
  [[ -n $helper && -f $helper ]] && bash "$helper" "$1"
}
rank_flag() (
  [[ $1 == run || $1 == stop ]] && tmp=$(mktemp "$results/.rank_and_push.loop.XXXXXXXX") &&
    printf '%s\n' "$1" > "$tmp" && mv -T -- "$tmp" "$flag"
)
systemctl --user show pe-rank-loop{,-15m5m}.service -p Id -p UnitFileState -p ActiveState -p ExecStart
loginctl show-user pi -p Linger
findmnt --mountpoint /mnt/t7 && df -B1 /mnt/t7 "$results"
readlink -e data/wallet_cache.db
"$py" -c 'import numpy, pandas, duckdb; duckdb.connect().execute("LOAD sqlite_scanner")'
```
Verify [unit paths](../deploy/systemd/README.md), enablement, `Linger=yes`, mount, space and silent imports.
Expect a regular cache on the drive. If missing, check for interrupted activation. Beside it verify
`eval-results` and `wallet_cache.db.lock` link to their paths under `data/`. Never unlink locks.
Supervised runs lock `$results/.rank_and_push_loop.lock`, `$results/.rank_and_push.lock`, then the cache.
Manual runs take the run lock first and get the loop lock at activation. Candidates use `<side>.lock`.

Keep settings and secrets private and in place. Each `.env` needs `SUPABASE_URL`, `SUPABASE_SECRET_KEY`,
`PE_BOOTSTRAP_OUTPUT=data/watchlist.json`, `RUST_LOG=info` for audits and `PE_BOOTSTRAP_LEADERBOARD_TOP_N=0`.
The positive `DEFAULT_LEADERBOARD_TOP_N` in `strategies/copy-trade/crates/bootstrap/src/config.rs` blocks discovery.
Give `SQLITE_TMPDIR` writable disk space and each checkout its own `PE_RANKER_PARQUET_DIR`.

## Health and progress
```bash
systemctl --user status "$unit" --no-pager
journalctl --user -u "$unit" --no-pager -n 16 \
  -g 'published batch_id=|latest_ranking rows|config_hash round-trip|LOOP_.*END|FATAL|TEMPFAIL'
"$py" "$tool" installed-request --root "$results"
for p in "$flag" "$results/rank_and_push."{pending,cycle}; do
  if [[ -L $p ]]; then echo "unsafe link $p"; elif [[ -f $p ]]; then head -n 2 -v "$p"
  else echo "absent $p"; fi
done
journalctl --user -u "$unit" -n 50 -f
```
Expect `active` with `run`. For prolonged `activating` check mount and execute permission.
With `-n` and `-g` the newest match comes first. Use Ctrl+C to leave the live journal.
After staging, use the cycle pointer. Forge has no SQLite shell. Read the candidate only while activity is
collected (first query) or payouts are read (second query). An open reader makes sealing, finalizing and
activating it fail, so end every query before.
```bash
run=$(cat "$results/rank_and_push.cycle")
side=$(jq -r .side_path "$run/cache_stage.json")
query "$side" "WITH h AS (SELECT json_extract(fresh_collection_json,'$.generation') AS gen,
json_array_length(fresh_collection_json,'$.wallets') AS total FROM cache_v2_migration_state WHERE singleton=1)
SELECT gen,total,(SELECT count(*) FROM activity_wallet_coverage_staging_v2 WHERE generation=h.gen)
AS receipts FROM h;"
query "$side" "SELECT generation,next_page_ordinal,distinct_markets FROM clob_payout_walk_state_v2;"
```
The receipt count takes about a minute. Match generation to the log. Receipts include exclusions.
The second query tracks open payout reads. If stalled check retries, space and locks. Expect
`LOOP_CYCLE_END` or `LOOP_RESUME_END` with status 0 and cleared pointers. The loop then waits
`SUCCESS_WAIT_SECS` in `strategies/copy-trade/ranking/rank_and_push_loop.sh`. `installed-request` prints the newest accepted
`fresh_v2` cycle's request path if that file exists. Match the journal's published ID and count to
`latest_ranking`. Compare Supabase with the batch's request by `publish_key` and `batch.config_hash`.
```sql
SELECT batch_id, created_at, git_sha, publish_key, config_hash FROM ranking_batches
ORDER BY batch_id DESC LIMIT 1;
```

## Stop, pause and restore
Stopping or disabling the loop needs the owner's explicit words each time except for installing a
merged release between cycles. Live settings changes and manual data deletions need them each time.
Keep other launchers off. Before draining record `live.flag`, `live.enabled` and `live.active`.
```bash
forge_control status
```
Stop on failed probes or an unknown `record.recorded_at`. **Drain** for maintenance. After writing
`stop` wait for `LOOP_STOP` or failure. The loop checks between attempts. Manual jobs ignore the flag.
```bash
rank_flag stop
```
**Interrupt** only for an emergency. The supervisor sends TERM to the group, then KILL after
`TERM_GRACE_SECS` in `strategies/copy-trade/ranking/rank_and_push_loop.sh`. Check recovery even on a clean 143.
```bash
systemctl --user stop "$unit"
```
**Pause** also stops the unit. Require `paused_complete: true`, no workers and free locks.
```bash
forge_control pause && forge_control status
pgrep -f 'rank_and_push|pe-bootstrap|rank_72hr|export_trades|latency_shift|push_ranking|rank_cycle_manifest'
if [[ -n ${side:-} && -e $side.lock ]]; then flock -n "$side.lock" true && echo free; fi
```
The probe spans both checkouts. A pause can defer cleanup. **Restore** only your own pause, and only when
copy trading is authorized to run (while switched off, never restore or start the loop without explicit
owner authorization). Check `prior_flag`, `prior_enabled` and `prior_active`. Pause reuses the record. Only
a fresh post-drain record guarantees `stop` and inactivity on restore.
```bash
forge_control restore && forge_control status
```
Expect the saved values and a null record. Restart a previously running loop only when authorized and ready
to resume.
```bash
rank_flag run && systemctl --user start "$unit" && forge_control status
```
Check all three pre-drain values. After interruption check status before continuing.

## Install a release between cycles
Only when copy trading is active and deployment is authorized: keep the loop running until the drain. Forge
does no builds. On the development machine use a clean checkout of the merged commit. Build outside the
repository under that worktree's Cargo target directory (`/mnt/data/cargo-target/<worktree>`).
```bash
( set -e
  changes=$(git status --porcelain); test -z "$changes"
  revision=$(git rev-parse HEAD); echo "$revision"
  mkdir -p "${CARGO_TARGET_DIR:?set CARGO_TARGET_DIR=/mnt/data/cargo-target/<worktree>}"
  build=$(mktemp -d "$CARGO_TARGET_DIR/forge-release.XXXXXXXX")
  cross build --release --locked -p pe-bootstrap --target aarch64-unknown-linux-gnu --target-dir "$build"
  binary="$build/aarch64-unknown-linux-gnu/release/pe-bootstrap"
  sha256sum "$binary"
  scp "$binary" "forge:/mnt/storage/tmp/pe-bootstrap.$revision"
)
```
After a successful copy use the printed commit and SHA-256 on Forge. Leave untracked files in place. Define two
helpers, again in every new shell.
```bash
check_hash() { printf '%s  %s\n' "$1" "$2" | sha256sum -c -; }
install_pair() (
  set -e
  changes=$(git status --porcelain --untracked-files=no); test -z "$changes"
  git checkout --no-overwrite-ignore --detach "$1"
  tmp=$(mktemp target/release/.pe-bootstrap.XXXXXXXX)
  install -m 755 "$2" "$tmp"
  check_hash "$3" "$tmp"
  mv -T "$tmp" "$boot"
  check_hash "$3" "$boot"
  unit_src=$(git ls-files "*/$unit")
  test -f "$unit_src"
  if ! cmp -s "$unit_src" "$HOME/.config/systemd/user/$unit"; then
    systemd-analyze --user --recursive-errors=yes verify "$unit_src"
    install -D -m 644 "$unit_src" "$HOME/.config/systemd/user/$unit"
    systemctl --user daemon-reload
  fi
  git rev-parse HEAD; git status --porcelain --untracked-files=no
  "$boot" pipeline-versions
)
```
```bash
revision='<full-commit>' sum='<build-sha256>'
binary="/mnt/storage/tmp/pe-bootstrap.$revision"
old=$(git rev-parse HEAD) backup="$boot.bak-$(git rev-parse --short HEAD)"
git status --porcelain --untracked-files=no
uname -m && file "$boot" "$binary"
echo "$old $backup" && sha256sum "$boot" "$binary"
"$boot" pipeline-versions
check_hash "$sum" "$binary" && "$binary" pipeline-versions
```
Require no tracked changes, ARM64, a matching build hash and only intended version changes. Record
both commits, hashes, versions, backup path and progress. Drain, then resolve pending work with the
installed release. Once both pointers are gone, pause. Back up once and check the commit is on main.
```bash
oldsum='<recorded-installed-sha256>'
( set -e
  check_hash "$oldsum" "$boot"
  if [[ ! -e $backup && ! -L $backup ]]; then
    tmp=$(mktemp target/release/.backup.XXXXXXXX)
    cp -p "$boot" "$tmp" && check_hash "$oldsum" "$tmp" && mv -nT "$tmp" "$backup"
  fi
  check_hash "$oldsum" "$backup"
  git fetch origin main
  git merge-base --is-ancestor "$revision" FETCH_HEAD
)
```
Require success. Install both parts. Check both hashes, commit, empty status and versions.
```bash
install_pair "$revision" "$binary" "$sum"
```
Stay paused on error. Resume from the last verified step with the recorded values. Keep the backup.
To revert, drain, resolve work and pause if running. Check the saved release can read the current cache and
loses no infrastructure mark: if the comparison prints one, the block installs nothing; ship a correction instead.
```bash
old='<recorded-old-commit>' backup='<recorded-backup-path>' oldsum='<recorded-installed-sha256>'
old_infra=$(git ls-tree -r --name-only "$old" | grep -E '(^|/)ever-infra-wallets\.txt$') &&
  git diff --exit-code "$old:$old_infra" "HEAD:strategies/copy-trade/ranking/ever-infra-wallets.txt" &&
  install_pair "$old" "$backup" "$oldsum"
```
Check the saved pair on rollback. Keep the cache and batches. After either verified install restore
the loop. Match the first cycle's `pipeline_versions.json` and published `git_sha` to the release.
Verify the change, accepted manifest and cleared pointers. Check the service takes that batch and
the loop starts the next cycle.

## When a cycle stops
Keep the journal, run directory, request, pointers and all cache files, including write-ahead logs,
receipts, spools and rename markers. Save fee refusals and scope before retry replaces scope.
- 75 retries with `run` and a pointer after `TRANSIENT_RETRY_DELAY_SECS` in `strategies/copy-trade/ranking/rank_and_push_loop.sh`.
- 77 on spool apply means refusal before writable open. This or collector failure triggers
  ordinary discovery. Datadash errors warn. Participant reads can return 75.
- Other failures, including 75 without a pointer, stop the loop. A refresh step can warn on 2 and continue.

### Pending publication or unaccepted candidate
Keep publishers off. Require one relative path per pointer and no links or mismatches. The wrapper
can rebuild the pending pointer from the cycle's saved request. Never replace that request.

With neither pointer after a verified acceptance only the cleanup is left. End your own pause, run
`bash strategies/copy-trade/ranking/rank_and_push.sh --resume-pending` and require `completed publication retention synchronized`.
Otherwise:
```bash
if [[ -f $results/rank_and_push.pending ]]; then
  request=$(cat "$results/rank_and_push.pending"); run=${request%/*}
else run=$(cat "$results/rank_and_push.cycle"); request="$run/ranking_publish_request.json"; fi
"$py" strategies/copy-trade/ranking/push_ranking_to_supabase.py --validate-request "$request" && sha256sum "$request"
side=$(jq -r .side_path "$run/cache_stage.json"); stage=${side%.db}.stage.json
jq -r .cache_sha256 "$run/cache_stage_record.json"
if [[ -f $stage ]]; then jq -r '.side_path,.fixed_path,.displaced_path' "$stage"; sha256sum "$stage"; fi
jq -r .publish_key "$request"
```
Match paths to `.side.stage.json`, the first validation hash to `cache_sha256` and the optional second
to the stage file's SHA-256. Only `PE_RANK_SCHEMA_TWO_CUTOVER=prepare` in `.env` holds activation on retry.
Look up the full `publish_key` in Supabase. Compare the returned ID with the latest batch above.
```sql
SELECT batch_id FROM ranking_batches WHERE publish_key='<full-publish-key>';
```
If a newer batch exists, keep publishers off and ask the owner. If still latest, finish verification.
Before a delayed first push recheck cache, payout and wallet ages against the `filter_active_rows` limits.
Resume reuses saved decisions. To publish set `PE_RANK_SCHEMA_TWO_CUTOVER=1` in `.env`.
```bash
bash strategies/copy-trade/ranking/rank_and_push.sh --resume-pending
```
Expect activation and exact batch verification, even between renames. Retries can return the same ID.
If rejected before activation, keep the request on hold. To undo an unaccepted two-file installation,
pause. Read `source_sha256` and `source_schema` from `.side.stage.json`. Restore the displaced file
and move the rejected cache to the vacant side path. Repeat the same command if interrupted.
```bash
rank_env "$boot" cache-restore-prior --fixed-db '<installed-path>' --backup '<displaced-path>' \
  --displaced-backup '<side-path>' --prior-sha256 '<source-sha256>' --prior-schema '<source-schema>' \
  --publication-request "$request" --pending-pointer "$results/rank_and_push.pending" \
  --final-stage-record "$run/cache_stage_record.json"
```
Expect `restored` and stay paused. The restore marker blocks reactivation. The command refuses without proof,
if Supabase still lists the key, or if it cannot ask. It cannot see a batch that was deleted since or a
publication still under way: rule out both first. Correct a published ranking through a new cycle.

### No request yet
With supervision off, fix the cause. An unfinished bulk load (`CACHE_SCHEMA_VERSION_BULK_ROOT` in
`strategies/copy-trade/crates/bootstrap/src/cache.rs`, version `-2`) resumes from receipts. Never change that version, bypass
index validation or start another generation mid-load.
For an activity hold on a completed generation, pause. Find `side` under Health and progress.
For older revisions or damaged histories preserve the candidate before adding `--full-read-wallets`
with comma-separated addresses. An excluded reread can erase history even on exit 0.
```bash
rank_env "$boot" cache-populate-activity-v2 --db "$side" --fresh-generation '<head-plus-one>'
```
Require success and check every repair receipt. After interruption reuse the same generation and options.
A reread cannot repair SQLite structure, receipts, certificates or manifests. For installed damage stay
paused for verified restore or reseed. Abandon a side only under complete pause with intact installed
cache, no pending pointer, no request and no activation underway. Archive its cycle pointer and preserve
the candidate, spool and staging files outside cleanup paths. Restore stopped intent before restarting.
After repairs keep the original batch count. Set `PE_RANK_SCHEMA_TWO_CUTOVER=prepare` in `.env`. A cycle whose
`cycle_configuration.json` lacks `"cache_lane": "fresh_v2"` ignores it: archive that cycle as above and start a
new one. Run with supervision off. Before starting a new cycle restore any post-drain pause.
```bash
bash strategies/copy-trade/ranking/rank_and_push.sh
```
Require `RANK_AND_PUSH_PREPARED_ONLY` and exit 2. Review the saved request under pending recovery.

## Repair participant coverage
Pause before request preparation. Find `run` and `side` above. Check interval, series and batch counts.
```bash
query "$side" "SELECT value FROM meta WHERE key='participant_discovery_coverage';"
query "$side" "SELECT batch_id,requested_count,activated_count FROM wallet_activation_batches
ORDER BY activated_at_unix DESC LIMIT 10;"
```

### Missing interval or series
Read every market from window start through the last possible trade, even after close. Retain page
audits, hashes and the wallet union, one address per line. Import trusts the interval. Use Unix seconds,
`0 <= from < through <= now`, end exclusive. Set the end-date floor one day before window start.
Use the `rank_market_recurrences` saved in the cycle's `cycle_configuration.json`, or `15m` if it has none.
Keep every matching `id:slug`. Added series replace coverage. Otherwise intervals must touch or overlap.
An earlier floor needs the whole prior interval. A merge otherwise keeps the later floor.
```bash
rec='<comma-separated-recurrences>' floor='<market-floor-unix>'
rank_env "$boot" participants-import --db "$side" --wallets '<accepted-union-file>' --recurrences "$rec" \
  --series '<id:slug,id:slug>' --end-date-min "$floor" --covered-from '<unix>' --covered-through '<unix>'
```
Check hash, unique count and coverage. Import saves wallets first and activates none. Repeat if interrupted.
For a short tail use positive `PE_BOOTSTRAP_PARTICIPANT_LOOKBACK_SECS` in `.env`. Overlap and full reads
for new series must fit `PARTICIPANT_WINDOW_SECS` in `strategies/copy-trade/crates/bootstrap/src/wallet_discovery.rs`.
Import wider coverage first. Defer activation and use a fresh audit path each time.
```bash
rank_env "$boot" winner-discovery --db "$side" --defer-activation --recurrences "$rec" \
  --end-date-min "$floor" --participant-audit "$run/participant_audit.$(date -u +%s%N).json"
```
Require `ok`. Check audit pages, interval and floor against stored coverage. Zero lookback skips the read.

### Inactive participants
Keep the original batch and requested count, even zero. Preview the full selection using
`PILE_ACTIVATION_MIN_TRADES` and `PREFERRED_SOURCE_BITS` in `strategies/copy-trade/crates/bootstrap/src/pile.rs`.
```bash
count='<positive-integer>'
query "$side" "SELECT wallet_hex FROM wallets w WHERE is_active=0 AND is_infra=0
 AND NOT EXISTS (SELECT 1 FROM purged_wallets p WHERE p.wallet_hex=w.wallet_hex)
ORDER BY CASE WHEN coalesce(trade_count,0)>=100 OR coalesce(dune_closed_markets,0)>=100
 OR (source_bits & 464)!=0 THEN 0 ELSE 1 END, dune_win_rate_bps DESC NULLS LAST,
 dune_closed_markets DESC NULLS LAST, trade_count DESC, wallet_hex LIMIT $count;"
```
Allow space for every history, including nonparticipants. Use a new ID per extra batch.
```bash
batch="$(basename "$run")-complete-<number>"
rank_env PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS="$count" "$boot" activate-next --db "$side" \
  --batch-id "$batch" --audit-csv "$run/$batch.csv"
```
Compare the audit with the preview and `activated_count`. On interruption or audit failure repeat with
the same ID, count and path. Clear holds and rerun under `prepare` as in No request yet.

## `-15m5m` checkout and unit: seeded cache
The `-15m5m` suffix identifies the checkout and systemd unit name; `pe-service` rejects 5-minute markets, so
this strategy requires both ranking recurrence settings below to select only `15m`.
Drain the outgoing checkout after verified publication. Require `stop`, inactivity, free locks,
no workers, no pointers and no pause record. Keep both caches.
```bash
systemctl --user disable "$unit"
source_db=$(readlink -e data/wallet_cache.db)
forge_control status
```
Expect disabled. Repeat setup with the other suffix in the same shell. Defer checks for new paths.
Require the same release, no pending work and both units off. Skip the next block for an existing
destination. For a new suffixed checkout use unused paths. If interrupted verify directories, links
and unit with both off, then resume at the first unfinished command.
```bash
cache=/mnt/t7/cache-15m5m
( set -e
  mkdir "$cache"
  mkdir -p "$results" "$HOME/.config/systemd/user"
  touch data/wallet_cache.db.lock
  ln -sT "$cache/wallet_cache.db" data/wallet_cache.db
  ln -sT "$PWD/$results" "$cache/eval-results"
  ln -sT "$PWD/data/wallet_cache.db.lock" "$cache/wallet_cache.db.lock"
  install -m 644 "strategies/copy-trade/deploy/systemd/$unit" "$HOME/.config/systemd/user/$unit"
  systemctl --user daemon-reload && rank_flag stop
)
```
In the destination's `.env` set `PE_RANK_SCHEMA_TWO_CUTOVER=prepare`,
`PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS=0` and `PE_RANK_CAPACITY_SAMPLE_SECS=10`. Require both recurrence
settings to select only 15-minute markets (`PE_RANK_MARKET_RECURRENCES=15m` and
`PE_BOOTSTRAP_MARKET_RECURRENCES='["15m"]'`), matching `pe-service`.
Leave service limits unchanged. Check space before every start, retry or manual collection.
First allow three times the seeds' full certified history size plus the source's last payout tables, spool
and exports. For a return allow installed size, catch-up growth, spool and write-ahead log. Add 50 GB
once to either estimate. Stay stopped if short. For a new seed only, use one lowercase `0x` address per
line. Exclude removed and infrastructure wallets. Use a finalized source with format-three certificates.
```bash
seed='<seed-file>'
LC_ALL=C sort -u "$seed" | sha256sum
rank_env "$boot" cache-init --db "$cache/wallet_cache.db" --wallets "$seed" --drops-from "$source_db"
```
Match `wallets_sha256` to sorted unique canonical addresses with one newline each. Check counts of seeds,
removals, infrastructure flags and wallets with drops (when a market or event became ineligible for a wallet).
Expect schema one. An identical retry reports `already_initialized` only before collection. Recheck setup.
In both directions run under `prepare` as in No request yet. Repair holds. At the prepared-only stop
find `run` and `side` as in Health and progress. Before publishing compare the source with the candidate.
```bash
"$py" strategies/copy-trade/ranking/capacity_sampler.py summarize "$run/capacity_samples.jsonl" &&
"$py" "$tool" drops-cover --source "$source_db" --target "$side" &&
before=$("$py" "$tool" participant-series --db "$source_db") &&
after=$("$py" "$tool" participant-series --db "$side") &&
PYTHONPATH=strategies/copy-trade/ranking "$py" - "$source_db" "$side" "$before" "$after" <<'PY'
import sqlite3, sys
from ever_infra_wallets import ever_infra_wallets
def marks(db):
    return ever_infra_wallets(sqlite3.connect(f"file:{db}?mode=ro", uri=True))
missing = set(sys.argv[3].split(",")) - set(sys.argv[4].split(","))
if missing: print("missing series:", *sorted(missing))
if marks(sys.argv[1]) - marks(sys.argv[2]): sys.exit("missing infrastructure marks")
PY
```
Expect a summary and silent comparisons with exit zero. Any missing or later drop, lost infrastructure mark or
missing series blocks the switch, except a series that `series_exclusion` in
`strategies/copy-trade/crates/bootstrap/src/market_scope.rs` excludes (no slug, or a test series). Keep both off and the request
intact on failure. The summary counts only with `qualified: true` (every attempt ended, no gap longer than three
intervals) and with all collection inside sampled attempts, which a repair run by hand is not. Otherwise keep the
first estimate with its 50 GB, go on, and measure the next cycle the same way, as one run under `prepare`.
Keep `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS=0` until a nonempty named extra batch fits with discovery
on and its whole collection measured. Remeasure if count or scope changes.
From a summary that counts, set `PE_RANK_MIN_FREE_GB` in `.env` to
`max(0, first_free_bytes - min_free_bytes - S)`, where `S` is `first_files["wallet_cache.db"]`. Round up to whole
decimal GB and add 20 GB for missed peaks.
`strategies/copy-trade/ranking/rank_and_push.sh` checks installed size plus this margin before copying. It reserves no space.
Existing candidates and publication retries bypass it. After approval follow pending recovery. Verify
batch and service admission. Restore any post-drain pause. Between cycles start only the destination.
```bash
rank_flag run && systemctl --user enable --now "$unit" && forge_control status
```
Expect active and enabled. On return the watchdog still checks the suffixed unit.

## Rules that never bend
**Hold publication for any missing wallet or trade in the followed universe.** Each exception needs
the owner's explicit words. Match recurrences and series. Use a floor no later than the cycle's.
Cover `[window start, window end + FILL_WINDOW_SECS)` even with discovery off (`strategies/copy-trade/ranking/rank_and_push.sh`).
`strategies/copy-trade/ranking/rank_cycle_manifest.py` holds inactive, removed or nontradeable participants outside the
exclusions below. Partial reads or a short activity window can trigger another generation. Parse
and aggregation failures can block ranking. Acquisition versions through 3 can log
`[unrepresentable-row]` without holding. Version 4 holds these exclusions.

**Infrastructure marks are permanent.** Combine `purged_wallets` rows with `reason='infra'`,
`wallets.is_infra=1` and `strategies/copy-trade/ranking/ever-infra-wallets.txt`. Rust embeds the file. Python reads it
from the checkout. Deploy both together. Keep skip logs and `[infra-excluded]` lines across retries.
Participant discovery skips exchange contracts and can lift a `proven_loser` removal. Infrastructure wallets
in the generation receive exclusion receipts without a fetch. They add no trades and never delay
publication. Pass one also filters them.

## A ranking for research
Do not use the wrapper for research. Ranking with it reads Gamma and replaces evidence even with the other skip
flags, and it can publish, with `--skip-rank` even old results.
Run both passes directly in a separate checkout without publishing credentials. Use a private copy of
one cycle's cache, export and run files. Forced DuckDB skips age checks. This example disables time decay.
```bash
( set -e
  py='<path-to-research-python3>' snap='<absolute-copy-directory>'
  out=$(mktemp -d); echo "$out"
  export PE_RANKER_ENGINE=duck PE_RANKER_PARQUET_DIR="$snap/parquet"
  end=$(jq -er .as_of "$snap/oracle_manifest.json")
  min=$(jq -er .min_trl "$snap/oracle_manifest.json")
  args=(--db "$snap/wallet_cache.db" --market-scope "$snap/market_scope.json" --out-dir "$out"
        --half-life-days 0 --as-of "$end" --min-trl "$min")
  "$py" strategies/copy-trade/ranking/rank_72hr_buyandhold.py "${args[@]}" --universe-from-trades --scheduled-only \
    --win-end "$end" --min-avg-per-month 0 --min-active-months 0
  "$py" strategies/copy-trade/ranking/latency_shift_rerank.py "${args[@]}" --ranked-csv "$out/ranked_72hr_buyandhold.csv" \
    --positions-csv "$out/qualifying_positions_72hr.csv" \
    --cache-stage-record "$snap/cache_stage_record.json" \
    --cycle-manifest-file "$snap/candidate_cycle_manifest.json" \
    --pipeline-versions-file "$snap/pipeline_versions.json"
)
```
For a subset replace `--universe-from-trades` with `--universe '<wallet-file>'`. Use one `0x` address
per line and remove duplicates ignoring case. Check the ranking and manifest in the printed directory.
If either pass fails, correct the inputs and use a fresh directory.
