# 35 — pe-service binary deploy runbook (VPS)

> This runbook deploys ordinary `pe-service`, including the #508 per-account live path that ships
> dark over the shared paper book. It does not deploy or configure the isolated Polymarket V2
> canary; see
> [`36-POLYMARKET-V2-CANARY-RUNBOOK.md`](36-POLYMARKET-V2-CANARY-RUNBOOK.md).

**Purpose.** The repeatable procedure for building the `pe-service` release binary and
deploying it to the VPS. Since release 2 (#744) the binary is swapped only while the unit is
disabled and stopped and a fresh process census is clear, followed by one start (steps 4–5).
Earlier releases swapped the binary under the running process and restarted once; that order is
unsafe while a pre-#744 binary may run, because an already-loaded old checkpoint cannot be fenced.

## Data API v2 phase-1 installation

As of the owner's **2026-11-02, 7:03 PM CT** decision, `pe-service` is disabled and stopped
after Data API v1 retirement. Before activation, capture read-only evidence of the unit's
enablement/activity and MainPID, the installed database's `meta.scope_drop_boundary_unix`,
account requested/effective modes, and the live-journal inventory. Recheck the supplied stopped
state, existing boundary marker, off/off modes and header-only journal against the installed
paths; retain the results with the deployment evidence.

The guarded deploy script takes its step-3 baselines (`unit.preflight`, `config.sha`) and runs
the staged checkpoint preparation only while the prior binary serves. On a unit that is already
disabled and stopped it skips them, swaps the binary, and then refuses to start it ("unit baseline
missing"). So run the **stopped-unit preflight** first, under the same deploy lock and with the
deploy script's seven arguments; the launcher runs it and then, only on success, the deploy script.

The preflight never touches the unit. Its gates come first:
- it refuses baselines the deploy script took while serving;
- it refuses any activation-attempt or recovery receipt, which stay with release-2 recovery (O2);
- it requires the disabled, inactive state without a MainPID.

It then withdraws its own earlier authorization (deleting `unit.preflight`, `config.sha` and its completion receipt,
then syncing the directory) before any other check. It runs every check again on each run:
- prior backup, unit policy, and the identity of the desired build;
- the seal check and the `--prepare-source-checkpoint` run (the
  [open-continuation census](#565-open-continuation-census-before-deployment));
- a clear census.

It publishes the authorization only when all of them pass, with the completion receipt first and the two baselines
copied from the immutable baselines the first run recorded. Any failure, signal or failed write leaves nothing
published, so the deploy script cannot start the unit. Each run keeps its outputs in its own attempt directory. If a
deploy run already swapped the binary without authorization and began no activation, the preflight runs its checks
with the installed build. The deploy script's stopped path then keeps the unit disabled and stopped through its seal
check, cleared census and binary swap, and its guarded activation **enables and starts** the unit. Record the
installed SHA, InvocationID, readiness, poll health and ERROR count for the acceptance window.
Request and replay contracts are canonical in the
[glossary](_GLOSSARY.md#data-api-v2-contract-pe-service-phase-1).

**Fix forward only:** a pre-v2 binary cannot read the venue. A failed activation leaves the
unit disabled and stopped, with all evidence retained, until a compatible fix ships. The older
rollback procedures below do not authorize a return to v1.

## Historical issue #557 generation activation

The procedure in this section applies only when a deployment creates a new paper-state generation;
issue #545 keeps the verified generation and uses the separate route below. The AC10 rehearsal is a
**mandatory pre-deploy gate**. Do not enter the generation activation driver's `guarded` state
without its recorded PASS evidence.

### Mandatory isolated rehearsal

Run the rehearsal from the final reviewed head with the exact staged binary and a VPS copy of
production state. Rehearsal isolation means all local durable paths and the bind address resolve to a
dedicated directory/port, the complete staged environment contains no service-role credential, and
the Polymarket venue remains real. It is not a special application mode and it is not permission to
write production Supabase.

1. Copy the stopped/checkpointed production SQLite main without opening it read-write:

   ```bash
   mkdir -p /home/sean/pe-rehearsal-557
   sqlite3 -readonly /home/sean/prediction-markets/paper_state.db \
     ".backup '/home/sean/pe-rehearsal-557/paper_state.db'"
   ```

   Copy the three logs and legacy-history input into that directory without changing the production
   files. Record source/destination SHA-256 values.
2. Create a **complete** rehearsal environment. Set all of these explicitly; no inherited production
   path or bind is permitted:

   ```text
   PE_BIND=<dedicated-loopback-bind>
   PE_EVENT_LOG_PATH=/home/sean/pe-rehearsal-557/paper.log
   PE_SOURCE_EVENT_LOG_PATH=/home/sean/pe-rehearsal-557/source_events.log
   PE_JSONL_LOG_PATH=/home/sean/pe-rehearsal-557/paper.jsonl
   PE_STATUS_PATH=/home/sean/pe-rehearsal-557/status.json
   PE_PAPER_STATE_DB_PATH=/home/sean/pe-rehearsal-557/paper_state.db
   PE_LEGACY_WALLET_HISTORY_PATH=/home/sean/pe-rehearsal-557/wallet_market_history.json
   ```

   Preserve every other required production environment entry, except put the Supabase publishable
   (`anon`) key in `PE_SUPABASE_SECRET_KEY`. The service-role key must not be present in the rehearsal
   environment or process.
3. Run `scripts/deploy/rehearsal_preflight.sh <rehearsal-env>`. Its database matrix must prove:

   - `anon` cannot execute any of the six service write RPCs while `service_role` can;
   - `anon` has no DML grants on the three live tables;
   - the privileged database connection observes one canonical C-ordered `accounts` census in which
     account IDs are unique and every requested/effective mode is `off`; and
   - each other reachable sink has RLS enabled, is not anon-owned, anon cannot bypass RLS, and no
     anon/PUBLIC/authenticated write policy exists.

   Its representative HTTP canaries must all return 401/403, including
   `service_watchlist_replace_v1` with the exact argument shape, and the marker-row query must remain
   zero.
4. Print and independently compare env-over-TOML effective bind/state/log/history paths before start.
   Run the staged binary against the rehearsal config and real venue. Let producers run for at least
   `ANCHOR_REFRESH_SECS`; use the canonical value and rationale in `docs/_GLOSSARY.md` rather than
   copying it here.
5. AC10 passes only when its acceptance bounds are met for reader continuity and drops, fence
   inspection, a full poll/refresh round, refused projection attempts, ERROR count, VmHWM, and the full
   D11 convergence record (duration, wallets/minute, errors/deferred, oldest final anchor age, and final
   due-wallet count) at the concurrency being shipped. Use `FIXFWD_SPEC.md` AC10 as the checklist and
   record every value; do not restate its numeric thresholds in this runbook. A failed or incomplete item
   is a deployment stop, not a waiver.

Archive the exact config, complete environment with secrets redacted, staged binary hashes, privilege
matrix/canary output, status snapshots, logs, and measurements with the issue evidence.

### Warm prepare and cutover

Prerequisites on the VPS, checked by the driver before it touches anything: `python3 realpath readlink
sha256sum b3sum sqlite3 psql flock systemctl ss stat od` on `PATH` (`b3sum` is a user-local
`cargo install b3sum`; run the driver with `$HOME/.cargo/bin` on `PATH`), `SUPABASE_DB_URL` exported
in the driver's environment (delivered over stdin to the launcher, never on a command line or in a file
on the host), and the rehearsal environment template carrying the publishable key in BOTH
`PE_SUPABASE_ANON_KEY` and `PE_SUPABASE_SECRET_KEY`. The version-one seed's three fresh logs are the
5-byte event-log header `EDGE\x01`, never zero-byte files: the migration verifies each header with a
reader before any writer opens the file.

The driver holds `/home/sean/.pe-deploy.lock` for its whole run and writes only the fixed
`/home/sean/pe-activation.json` manifest as activation authority. Its state order is
`seed → prepared → prechecked → guarded → archived → reset → switched → started → verified`, with
`refusing` as the durable transient state for a post-start refusal. Use a unique `activation_id`; a
different id is refused while the manifest is non-terminal.
When creating a new `seed` manifest, the driver first queries all five archive tables and refuses an
id that already stamps any row, including an id from an earlier terminal activation. Existing-manifest
resumes do not repeat that new-id check. When a prior terminal manifest records reset metadata, its
durable fact also makes zero or partial archive-column presence a corruption during this new-id check;
the driver refuses before seed creation and leaves the terminal manifest unchanged.
The lock is a provisioned root-owned mode-`0644` file. The driver only opens it read-only and refuses
when it is absent; it never creates or touches the production lock.

Stage the exact release binary, the complete service and rehearsal environment files, and the full
`smoke-test/service.toml` from the reviewed merge commit. The driver changes only the bind and
generation path owners in that full TOML. Preview first:

```bash
SUPABASE_DB_URL=<session-pooler-url> scripts/deploy/activate_generation.sh --dry-run \
  --activation-id <id> \
  --generation-dir /home/sean/prediction-markets/gen/<generation> \
  --source-v1-main <production-v1-main-copy> \
  --legacy-history <captured-legacy-history> \
  --staged-binary <reviewed-pe-service> \
  --config-template <merge-commit-service.toml> \
  --rehearsal-env <complete-rehearsal-env> \
  --service-env <complete-production-env> \
  --merge-commit <reviewed-40-hex> \
  --bind <production-bind> --rehearsal-bind <dedicated-loopback-bind> \
  --bankroll <fresh-bankroll>
```

Before starting the driver, pause the ranking loop that publishes from an operator host that can reach
Forge and verify the recorded and live state. Name its checkout explicitly (`prediction-markets`, or
`prediction-markets-15m5m` once the 15/5-minute loop publishes, `docs/26` "Second loop") and use the
same checkout for the pause, status, checkout update and restore below; the helper derives the unit from
it:

```bash
CHECKOUT=prediction-markets   # the publishing checkout
scp scripts/deploy/forge_pause.sh forge:/tmp/forge_pause.sh
ssh forge "PE_FORGE_CHECKOUT=\$HOME/$CHECKOUT bash /tmp/forge_pause.sh pause"
ssh forge "PE_FORGE_CHECKOUT=\$HOME/$CHECKOUT bash /tmp/forge_pause.sh status"
```

The activation driver runs on the VPS, which cannot resolve or reach Forge. The Forge pause is
therefore an operator invariant; the driver verifies its consequence by requiring the ranking batch
to remain frozen. Run the same driver command without `--dry-run`. While the old service still trades,
`seed` creates the empty schema-v1 generation and `prepared` migrates it with
`--exit-after-anchors`. If a crash leaves a version-two main before the `prepared` manifest rename, the
driver re-enters that command so the binary completes or verifies the machine-owned `installed` phase
and activation-tail bindings; table counts alone never adopt it. At `prechecked`, the driver records the
latest ranking batch and evaluates the canonical due-wallet rule from `docs/_GLOSSARY.md`. A nonzero
result stops. Only an explicit owner decision may be supplied as the exact
`--approve-due-subset <count>`; it is durable in the manifest.
Immediately before `guarded` disables or stops the service at T0, the driver re-reads the latest batch
and refuses with the service untouched if it differs from the `prechecked` batch.

Before T0, old state paths are resolved exclusively from the installed `.env` and service TOML, whose
hashes are bound in the manifest. The driver never parses `ExecStart`, `EnvironmentFile`, or other unit
text. Instead it proves ownership from the running `MainPID`: `/proc/<pid>/exe` matches the installed
binary; `/proc/<pid>/cwd` equals the service root and owns normalization of the relative config argv; argv
is exactly `<installed-binary> <installed-config>`; and every variable the installed environment file
defines under the shared strict data parser is present with an equal value. Any
process variable not defined by that file must be one of exactly `CREDENTIALS_DIRECTORY`, `HOME`,
`INVOCATION_ID`, `JOURNAL_STREAM`, `LANG`, `LOGNAME`, `MEMORY_PRESSURE_WATCH`,
`MEMORY_PRESSURE_WRITE`, `PATH`, `SHELL`, `SYSTEMD_EXEC_PID`, `USER`, or the wrapper-owned
`PWD`, `SHLVL`, `OLDPWD`, or `_`. `CREDENTIALS_DIRECTORY` must equal
`/run/credentials/pe-service.service`; every other extra is refused. `LD_PRELOAD` and
`LD_LIBRARY_PATH`, and `LD_AUDIT` are refused even when the installed environment file defines the
same value.
Environment files are data, never shell. Write settings as plain `NAME=value` physical lines. Blank
lines and lines whose first non-whitespace character is `#` or `;` are ignored, but a backslash
anywhere in a physical line is refused. Assignment names have no leading whitespace, `=` has no
adjacent whitespace, and `export` is not accepted. Values are either unquoted with no leading or
trailing whitespace and no quote, or wholly single/double quoted with no backslash or matching quote
inside. There is no expansion or continuation; every rejected physical line reports its line number.
The wrapper-owned `PWD`, `SHLVL`,
`OLDPWD`, and `_` names are stripped from the expected set because they do not affect the binary;
`/proc/<pid>/cwd` proves the working directory separately.
One systemd snapshot supplies `ActiveState`, `MainPID`, `InvocationID`, and `ActiveEnterTimestamp` before
the `/proc` proof, and an identical second snapshot must follow it. The loaded manager state must also
report `NeedDaemonReload=no`. Staged templates are not an old-state authority. Immediately before each
rehearsal preflight and execution, the driver rechecks the staged rehearsal environment, config, and
binary against their manifest hashes. Staging runs under a restrictive umask, and secret-bearing
environment files are mode `0600` from their first open. `guarded` starts T0 by disabling and stopping
`pe-service`.
`archived` copies every pre-T0 artifact without deleting it. `reset` applies the activation-stamped
single Supabase transaction and requires its five stamped counts to equal the recorded pre-reset census.
The five archive tables may lack their `activation_id` columns only before the manifest carries reset
metadata. Once `state >= reset` or `archive_counts` is durable, a zero- or partial-column result is
corruption and rollback stops after making the service inactive and disabled.
`switched`
hash-verifies and atomically adopts config, complete environment, and binary, then prints and validates
their effective paths. The persistence invariant is exact: artifacts are replaced in place at the paths
the running process proves it uses, so any unit that started the current process starts the next one
identically. Unit-file edits are outside the driver's control; it neither parses nor reloads them, and
drift is caught by the next activation's pre-T0 proof or by the immediate post-start proof. Every unit
bit is read from the exact output of `systemctl is-active` and `systemctl is-enabled`: only
`active`/`inactive`/`failed` and `enabled`/`disabled`, respectively, are accepted; transitional,
runtime-only, static, or manager-error results stop the driver. `started`
adopts an already-running exact generation or runs `systemctl enable pe-service` followed by
`systemctl start pe-service`, repeats the complete
running-process proof against the adopted artifacts, and records its `InvocationID` plus
`ActiveEnterTimestamp`. Both the `started` and `verified` proofs require the unit to be active and
enabled. `verified` repeats that proof before the manifest advances,
then waits for the production bind and for `status.json.updated_at` to be newer than that recorded
invocation: the binary binds its listener and starts the status writer only after the boot walk of the
approved due subset, so the deadline is 120 seconds per approved wallet (at least 300 seconds), and the
proved invocation must remain the running one throughout the wait. It then
rechecks both `InvocationID` and `ActiveEnterTimestamp` before continuing. It requires the latest ranking
batch to equal the frozen manifest batch, and proves the bind and permanent paths, the boot census recorded in the manifest (wallets anchored by this boot vs. carried over; the count is not compared with the precheck's due count, which ages while the driver waits), producer/critical-task health, fresh Supabase book, successful watchlist projection,
and refreshed materialized view. If the new-process proof fails either while entering `started` or at the
top of `verified`, or if any later material verification fails (bind, readiness/status, invocation,
frozen batch, approved walk, prepared generation, materialized view, fresh Supabase book, or
projection), the driver first atomically records `state=refusing` and the timestamped refusal intent.
It then attempts both disable and stop even if either command fails, proves the exact inactive and
disabled states, appends that intent to `post_start_refusals`, removes the recorded invocation fields,
and atomically rewinds the manifest to `switched`. A run resumed in `refusing` repeats this quiesce and
rewind sequence before any forward work. Frozen-batch drift after T0 also records `forward_blocked`; that activation
cannot run forward again and must use `rollback_generation.sh`. After any repairable refusal, the
operator chooses either to re-run the same activation (which starts and verifies the generation again)
or to roll it back. The operator-held pause on Forge remains in place through either decision.

The final signed-in site check cannot be automated because the site uses Google single sign-on. The
driver therefore prompts the operator to inspect the fresh era and records `site_confirmed_by` and
`site_confirmed_at` in the manifest before advancing to `verified`. A non-interactive
invocation must include `--site-confirmed`; that flag is the operator's attestation that the signed-in
check was performed, not an automated site probe. This interactive attestation is the sole verification
exception that leaves the service running at `started`; supply the attestation on the next identical run
or choose rollback.

After the driver reaches `verified`, update that Forge checkout to the exact merge commit and restore its
recorded flag, enablement, and activity independently on Forge itself:

```bash
ssh forge "cd ~/$CHECKOUT && PE_FORGE_CHECKOUT=\$HOME/$CHECKOUT scripts/deploy/forge_pause.sh restore"
ssh forge "cd ~/$CHECKOUT && PE_FORGE_CHECKOUT=\$HOME/$CHECKOUT scripts/deploy/forge_pause.sh status"
```

Do not restore Forge before `verified`: the driver checks the frozen batch again during verification.

Re-run the identical command after interruption or reboot. Each external boundary is rechecked, and
the first incomplete durable state resumes. Never edit the manifest or substitute a repository
checkout for its staged artifact paths. Before live use, run the network-free recovery proof:

```bash
bash scripts/deploy/test_activate_generation.sh
```

### Generation rollback

Rollback is also locked and resumable:

```bash
SUPABASE_DB_URL=<session-pooler-url> \
  scripts/deploy/rollback_generation.sh --activation-id <id>
```

It accepts every state from `guarded` onward, including a durable `refusing` intent, and records
`rolling_back` first without discarding any refusal or forward-blocking audit fields. It then immediately
disables and stops the service and proves it inactive and disabled. Only then does it validate archived
config/environment/binary sources when `archive_artifacts` is durable; before that manifest fact exists,
the installed artifacts must still match the pre-T0 hashes recorded by the driver. It reads the durable
archive stamp only after those checks. The database restore and materialized-view
refresh run only when stamped archive rows for this activation exist, and restored counts are compared
only after that restore. It then restores artifacts when an archive was recorded, enables and starts the
old generation, and proves the unit active and enabled with the running executable hash equal to the old
binary before recording `rolled_back`. A forward rerun of that id is thereafter refused. Retain the
manifest, generation, and pre-T0 archive for audit.

## Issue #545 schema-two financial-era activation

This route changes financial semantics inside the already-verified #557 generation. It does not
create a generation, stage new state paths, invoke `seed_v1_empty.sh`, or replace
`/home/sean/pe-activation.json`. The latter is read-only generation/activation identity;
`/home/sean/pe-financial-era.json` (`kind: financial-era-v1`) is the sole financial-transition
manifest.

This section is the **first-era activation** route. Its `Legacy17` initialization, installed-old
artifact checks against #557, `rehearsal545.sh`, schema/config installation and absent-fixed-path
manifest retirement apply only before the generation's first Start. After a verified financial era,
use the [#770 successor route](#770-successive-financial-era-paper-pl-reset); it uses the currently
installed old authority and atomically replaces the fixed manifest without removing it first.

### Bounded final-head rehearsal

Run the final-head harness before financial activation. Pass the same reviewed `service.toml` and
complete environment paths that will be supplied to the financial-era driver's `--target-config`
and `--target-environment`; the required positional argument is the reviewed full Git object
identity:

```bash
scripts/deploy/rehearsal545.sh --dry-run \
  --target-config <reviewed-service.toml> \
  --target-environment <reviewed-production-env> \
  <reviewed-40-hex>
read -r SUPABASE_DB_URL < <mode-0600-session-pooler-url-file> && export SUPABASE_DB_URL
PE_REHEARSAL_ROOT=<fresh-root-for-this-attempt> PE_REHEARSAL_BIND=<loopback:port> \
  scripts/deploy/rehearsal545.sh \
  --target-config <reviewed-service.toml> \
  --target-environment <reviewed-production-env> \
  <reviewed-40-hex>
```

Load the database-admin URL from a mode-0600 file with `read -r … && export`, never as an inline
`NAME=value` prefix or `$(<file)` substitution: both print the value under shell tracing, which the
driver's own confidentiality tests forbid. Run each attempt under an explicitly assigned fresh
`PE_REHEARSAL_ROOT` with no `PE_REHEARSAL_COPY_DIR` or `PE_REHEARSAL_EVIDENCE_HASH_FILE` override
(an override is taken verbatim and may point anywhere): the harness writes fixed-name artifacts per
revision under the root and its evidence binds the result manifest by absolute path, so a fresh root
preserves every earlier attempt and never reuses a copy an earlier attempt's binary has already
mutated. Reuse a root only to resume with an untouched copy; never delete an earlier attempt's root.

The no-target `--dry-run <reviewed-40-hex>` form used by CI is intentionally a path-independent
parser/syntax check. The reviewed target pair remains accepted in dry-run and is mandatory for an
actual rehearsal; if either target flag is present, both must be present.

The harness requires `/home/sean/pe-activation.json` to be `verified`, reads the active generation
from it, and checkpoints its SQLite database, all three framed logs, and the captured legacy-history
input. The rehearsal and the driver's `prepare` accept an installed schema-2 generation written at or
after #556 with a nonempty membership (#567): the rehearsal child upgrades only its private copy, and
in the canonical route the production file is written only inside Start, after the stop at
`prepared`. Any read-write open by the reviewed binary would upgrade the production file in place
and strand the installed binary's rollback, so never run the reviewed binary's `--report`,
`--backfill-supabase`, or an ordinary start against the production paper state before Start. Before
starting the child, the harness runs the reviewed binary's `--update-paper-migration-paths` on the
private copy, which verifies the recorded activation prefixes against the copied logs and rewrites
only the copy's recorded log paths (the installed migration record binds absolute paths, #570); the
production record is never touched. A new or reused copy must have a `copied.sha256` inventory
containing `paper_state.db`, the three framed logs, `wallet_market_history.json`, `source.identity`,
and every present checkpoint manifest, `.receipts` companion and `.invalidation` authority file,
and pass
`sha256sum --strict -c` before use. `PE_REHEARSAL_BIND` is mandatory and must be a numeric loopback
address with a nonzero port different from the installed service's port; the harness passes it to
the child as `PE_BIND`, derives the readiness URL from it, and runs against real first-party venue
endpoints.
The #557 activation manifest is inherited-generation and installed-old authority only. The harness
requires its full production schema and exact six-artifact inventory, verifies the installed old
binary/config/environment against those #557 hashes and destinations, and reads the active generation
from it. The explicit #545 config and production environment are independent reviewed targets: their
paths need not equal any #557 staged path, and the harness hashes their bytes directly. If legacy
`PE_REHEARSAL_CONFIG` or `PE_REHEARSAL_ENV` is present, it must resolve to the corresponding explicit
target path; an arbitrary override is refused.

The reviewed binary and config are copied first into a private rehearsal artifact directory, with
the copied files installed mode `0500` and `0400`, respectively. Their copied bytes are hashed,
self-validated, evidenced, and executed; later replacement of either supplied target path cannot
change the rehearsal invocation. Immediately before execution, the harness re-hashes the private
binary, config, and sanitized environment against their recorded identities. Its hash-bound watch
log also records that the resolved `/proc/<service_pid>/exe` path equals the private binary path.
The reviewed production environment must carry a publishable/anon-class value in
`PE_SUPABASE_ANON_KEY` and a distinct secret/service-role-class value in
`PE_SUPABASE_SECRET_KEY`. Write the reviewed file using the strict plain `NAME=value` grammar above;
syntax whose systemd interpretation could differ, including any backslash or `export` prefix, is
refused with its physical line number. The harness deterministically creates its own mode-`0600`
sanitized derivative by replacing only those two assignments with the publishable value; each
assignment must occur exactly once. The shared strict data parser validates both the target and
derivative without executing either. Preflight requests only the URL and two Supabase service variables, so target-file
`SUPABASE_DB_URL` and `PG*` assignments never enter its shell. It passes only that derivative to
`rehearsal_preflight.sh` and to the service child. The preflight accepts a modern
`sb_publishable_*` key or a legacy JWT with `role=anon` and
rejects a modern secret key, service-role JWT, malformed key, or mismatched slots before any HTTP
request. It receives the database-admin URL through an fd-backed environment handoff in a separate
sanitized process, passes it only to sanitized `psql` children, and removes its marker rows on every
exit. The service then starts under `env -i`
with only the explicit `ServiceConfig` environment allowlist and fixed rehearsal overrides;
the production service-role credential, `SUPABASE_DB_URL`, `PGDATABASE`, `CREDENTIALS_DIRECTORY`,
and unrelated inherited variables cannot reach it.

Path and cadence overrides are environment variables, not flags:
`PE_REHEARSAL_ROOT`, `PE_ACTIVATION_MANIFEST`, `PE_REHEARSAL_RELEASE_ROOT`,
`PE_REHEARSAL_BINARY`, `PE_REHEARSAL_COPY_DIR`, `PE_REHEARSAL_BIND`, `PE_REHEARSAL_TIMEOUT_SECS`,
`PE_REHEARSAL_POLL_SECS`, and `PE_REHEARSAL_EVIDENCE_HASH_FILE`.

The four concurrent observers are the status-file poller, reader-drop classifier, fence/anchor
census, and write-refusal counter. A fifth, privileged account observer runs synchronously before
the child starts and again after it has exited. Each decision pass also queries the staged process's
real `/health/ready` endpoint at the dedicated loopback bind and requires HTTP success plus
`ready: true` with no reported issues (the empty `issues` field may be omitted); status freshness
and critical-task assertions remain independent requirements. Before the publishable-only child is
started, the descriptor-fed privileged preflight queries `accounts` once and emits its canonical
C-ordered count and SHA-256 receipt after proving unique account IDs and requested/effective modes
of `off` on every row. The child still receives no service-role credential. Consequently, its fresh
status must contain the authorization-denied `live` shape: `stale: true` and an empty `accounts`
list. Any other child shape fails the rehearsal because it is evidence that a privileged credential
reached the child; the child snapshot is not compared with the privileged census. On the
PASS-candidate path the harness applies the canonical
[`rehearsal_quiescence`](./_GLOSSARY.md#configuration-defaults--concrete-values) rule: it verifies
the production unit's stop policy, sends the child SIGINT, requires a clean exit within that unit's
stop timeout, and refuses a forced or failed shutdown. It then requires the child's post-shutdown
status with the final-only critical `status_writer` `stopping` marker, every other critical owner
stopped without failure, and `ws_sink_poisoned=false`. A missing, stale, or malformed final status
refuses PASS. The descriptor-fed privileged observer then takes a second
canonical account census. PASS requires both censuses to be safe and identical in count and digest.
The run stops at the first complete same-invocation proof, the first unsafe observation, process
exit, or its bound. PASS requires the reviewed revision, a complete ordinary poll after start,
at least one position anchor installed after launch, real readiness, healthy critical owners,
identical safe before/after privileged account censuses, the expected authorization-denied child
snapshot, and no credit loss, unexpected fence/error, or successful database write. A nonzero
`reconciliation_obligations_dropped_total` in any fresh observed status aborts the run; before PASS,
the handled-shutdown final status is the authoritative last observation and must also report zero.
The quiescence rule owns no timeout of its own: the deadline is the production unit's configured
stop timeout, an owner-managed setting the rehearsal reads and the driver rechecks. The binary's
cooperative stop (issue #599) stops poller admission and cancels every started reconciliation
operation at its next await (accepted durable effects stand; an undisposed obligation is rebuilt
from the source log at the next boot); the orchestrator drain begins after the producers join and
main's persistent control senders drop, and completes once queued controls and any in-flight fanout
send are released. Its backstops (`SHUTDOWN_DEADLINE`, the
bounded abort joins, the final-status pass) are not a single bound and can exceed a short unit
timeout only when an owner fails to stop cooperatively, in which case the unit's kill is the last
resort (issue #600).
Websocket socket recycles (`dropping socket`) are recorded as `drops` and do not fail the run. For
this rehearsal, an
unexpected fence is a `wallet_fences` row whose cause is outside the explicit incident-reviewed
allowlist in `rehearsal545.sh`; membership in `WalletFenceCause` alone does not make a newly
observed fence expected. Immediately before PASS, the harness synchronously rescans one exact
complete service-log prefix, validates the final status, queries the anchor row count against its
pre-launch baseline and the unexpected-fence database observation, and takes the final privileged
account census.
The result binds that prefix's byte length and SHA-256 plus the database and census values; unsafe
evidence arriving while readiness is in flight therefore fails the same invocation. The harness
prints `REHEARSAL545_PASS` or `REHEARSAL545_FAIL` and writes a `rehearsal545-evidence-v1` JSON file. That
file records PASS/FAIL, the SHA-256 of the result manifest, its absolute path, and the rehearsed
binary's revision, embedded BLAKE3 identity, file SHA-256, activation ID, canonical generation
directory, copied-state manifest SHA-256, exact passing readiness-body SHA-256, config SHA-256, and
both environment identities. `environment_sha256` is the reviewed production target;
`rehearsal_environment_sha256` is the generated publishable-only derivative. Preserve and review the
JSON file and its result manifest. The result manifest records each privileged census's count,
SHA-256, and safety result plus `account_census_before_after_identical`; the outer JSON's
`evidence_sha256` binds those fields as part of the exact result-manifest bytes. The result manifest
also records `legacy_continuations=N:<digest>`. It counts terminal pre-#545 version-2 continuations
in the checkpointed copy and hashes their sorted source-trade IDs. The copy is production's state at
checkpoint time. The financial driver requires this row and carries it into its bound rehearsal
object. `harness_bundle_sha256` binds the ordered harness closure (`rehearsal545.sh`,
`generation_common.sh`, and `rehearsal_preflight.sh`); the driver accepts evidence only from its own
tree's identical closure. `final_status_sha256` is the SHA-256 of the copied rehearsal generation's
preserved `$copy_dir/status.json` whenever that file exists and is `absent` only when it does not. On
an outcome without a validated final observation it identifies only the latest preserved status;
validity is a separate PASS predicate. Preserve that status file under the fresh rehearsal root with
the evidence. `unit_kill_signal`, `unit_timeout_stop_secs`, `shutdown_signal_unix`, and
`shutdown_elapsed_secs` record the observed stop policy, the auditor's final-status freshness
threshold, and measured shutdown duration. Attempt review must confirm that the harness-bundle digest
equals the merged tree's bundle, the final-status digest equals the preserved file whose payload has
`ws_sink_poisoned=false`, shutdown elapsed is within the unit timeout, and `credit_loss=0`. The driver
compares the production identity to `--target-environment`, binds both before entering `prepared`,
and revalidates them from disk before entering `guarded`. The copy manifest, result manifest, and
outer JSON use the shared durable atomic-write primitive. It synchronizes the file, renames it, and
then synchronizes the parent directory.

The mandatory production rehearsal is the PostgREST-level authorization proof: it runs the real
service through the target project's PostgREST endpoint with the publishable key in both credential
slots and requires the child's denied account read to surface as `live.stale: true` with an empty
`live.accounts` list. CI does not install a PostgREST daemon solely for this proof because that would
add a new infrastructure dependency outside this service/schema change; instead, the PostgreSQL
scenario proves the real candidate-schema grants under `anon` and `service_role`, and the service
unit test proves that PostgREST 401/403 responses select the stale, empty boot snapshot. These CI
checks do not replace or waive the production rehearsal.

Before `QualificationStarted`, installed artifacts and `ConfigEra::Legacy17` stay active. Its two
superseded values are compatibility data and never enter corrected economics. The old 17-name
contract is verified before the guarded mutation. Only after the physical Start does the driver
install the financial authority and multi-account live schemas, seed the Start identity, migrate to
`ConfigEra::Financial15`, refresh `wallet_live_stats_mv`, adopt the reviewed files, and start the
service. The live-schema boundary converts both `live_positions` quantity columns from the deployed
`bigint` shape to `numeric` without changing existing whole-contract values. An optional
`risk_halt_release_hash` remains separate incident control. Do not apply the 17→15 boundary early.

Run the exact reviewed driver command on the production host:

```bash
read -r SUPABASE_DB_URL < <mode-0600-session-pooler-url-file> && export SUPABASE_DB_URL
scripts/paper_reset/activate_financial_era.sh \
  --target-binary <reviewed-pe-service> \
  --target-config <reviewed-service.toml> \
  --target-environment <reviewed-production-env> \
  --paper-log <active-generation-paper.log> \
  --source-log <active-generation-source_events.log> \
  --live-journal <active-generation-live_journal.log> \
  --paper-state <active-generation-paper_state.db> \
  --fresh-bankroll <amount> \
  --rehearsal-evidence <rehearsal-evidence-json> \
  --ranking-batch-id <id> \
  --membership-json <canonical-membership-array.json>
```

The driver requires the real #557 activation manifest to be `state: verified`. That manifest owns
only the inherited generation identity: `activation_id`, canonical `generation_dir`, `merge_commit`,
bankroll, source-v1-main evidence, legacy-history evidence, and the #557 artifact inventory. Before
creating the financial manifest, the driver proves the installed old binary, config, and environment
match the #557 artifact hashes and installed destinations. The reviewed #545 target is independent:
its binary self-reports its revision and BLAKE3 under `--verify-staged-identity`, and the driver binds
the binary/config/environment SHA-256 values to the rehearsal evidence. A #545 target is neither
path-equal nor revision-equal to the inherited #557 artifacts. Before it creates the financial
manifest or can approach Start, the driver also requires the reviewed production
`PE_SUPABASE_SECRET_KEY` to be a modern `sb_secret_*` key or a legacy JWT with `role=service_role`;
the validator reads that value through the data parser rather than argv. The publishable-only
rehearsal derivative is never adopted as production. Before the financial manifest is created, the
same parser refuses `LD_PRELOAD`, `LD_LIBRARY_PATH`, and `LD_AUDIT`. Every offline rollback-check,
prepare, and Start invocation receives target-file assignments only through the shared service
configuration allowlist; unrelated target assignments are not exported. After Start, each artifact
adoption hashes the copied temporary file and compares it with the manifest's reviewed digest before
the destination rename; drift refuses without replacing the installed file. The Start hot-config
identity is not an operator assertion:
while the service is inert, the driver exports the database rows that the 17→15 migration retains to
a mode-private temporary file. The database helper reads the credential-bearing URL from its named
environment variable and exports `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`, and optional
`PGSSLMODE` from it for `psql`; the URL is never in argv. The Rust prepare owner parses the rows as
`ConfigEra::Financial15` and calls
`RuntimeConfig::canonical_hash`. The membership-proofs identity is likewise a Rust-owned BLAKE3 of
the exact manifest membership array plus each member's current complete-history, coverage, latest
position-anchor, and position-validation records. Missing or inconsistent evidence fails prepare.

There is no durable activation policy artifact in the current repository, so Start carries no
separate policy identity. `QualificationStarted` binds the reviewed artifact, effective static
configuration, Rust-derived hot configuration, generation and activation, ranking batch, fresh
bankroll, membership and its proofs, and schema, parser, and financial-semantic model versions.

The exact resumable forward order is `rehearsal PASS → prepared → guarded → started → verified`.
Creating `prepared` records the verified #557 identity and source/history evidence; the independently
reviewed target identities; durable paths; ranking/membership inputs; fresh bankroll; and every
rehearsal binding named above without changing service or financial state.
Before any stop intent, the `prepared → guarded` transition rereads the bound evidence JSON and result
manifest, verifies the recorded hash, requires PASS, and requires the activation/generation,
copied-state/readiness, reviewed config/environment, revision, embedded BLAKE3 identity, and binary
SHA-256 to remain exact, including both the reviewed production-environment hash and the sanitized
rehearsal-environment hash. A missing, changed, failed, or mismatched rehearsal is a typed
`REHEARSAL_REFUSAL` and leaves the service and financial state untouched. Identical reruns preserve
the original binding. After that gate, the driver records stop intent, stops the service once, proves
it inert, verifies the old 17-name contract, takes and verifies a complete SQLite online backup,
records the remote census and all three log identities, and invokes the staged network-free
`prepare` command. That command scans the logs and returns the exact Start payload and expected
synchronized receipt; it does not mutate them.

From `guarded`, the driver archives/resets the remote paper state, invokes the network-free local
reset/Start, and then records the post-Start database boundaries in this order:
`authority-schema-intent → authority-schema-installed → live-schema-intent →
live-schema-installed → authority-start-seeded → financial-config-migration-intent →
financial-config-migrated → wallet-live-stats-refresh-intent →
wallet-live-stats-refreshed`. It then adopts the reviewed files, starts the service once, records
`started`, and exits. A rerun from `started` performs the first invocation-fresh verification and
records `verified`.

`started → verified` checks the installed identities; guarded log-prefix continuity; exact local and
remote Start/fresh-financial state; applied hot hash; ranking and membership; public projection;
required producers and critical owners; and accounts off, unarmed, fresh, and free of dispatch work.
It also queries the proven installed invocation's numeric-loopback `/health/ready` endpoint exactly
once and requires HTTP success, `ready: true`, and no issues. Readiness has no wait loop: if either the
invocation-fresh status proof or that one endpoint response is not already complete, the command fails
immediately and the operator reruns the same command. There is no soak, dwell, repeated sample, or
site approval. The public materialized-view evidence at this stage is its durable pre-start refresh
receipt, not a row comparison against the live `wallet_live_stats` base view: after service start,
new financial writes may legitimately make that base view newer than the scheduled snapshot.

`--rollback-before-start` is the only rollback route. Rollback-check scans and validates an exact
manifest-bound complete Start before consulting mutable status or live posture. A complete Start
forces roll-forward even when the shell manifest or status is missing or stale. Only the no-Start path
requires the pre-Start posture and may repair a partial final frame; it restores only from the durable
activation archive and complete SQLite backup. After the remote archive restoration it records
`rollback-wallet-live-stats-refresh-intent → rollback-wallet-live-stats-refreshed` while the service
is inert, then starts the old service and records `rolled_back`. A no-mutation rollback skips the
remote restore and refresh. At or after Start, rollback is forbidden: preserve the append-only era and
recover with a compatible reader.

An existing `prepared` manifest remains bound to its original target. When that binary is safe,
the normal retirement route is `--rollback-before-start` with the same target/config/environment,
evidence, and membership arguments recorded by that manifest. From `prepared`, a successful
no-Start check records `rolled_back` with `no_financial_mutation: true`. The rollback route must
**NOT** be used to retire a manifest whose bound binary is the pre-#605 one: the driver's identity
checks force rollback-check to execute that original target, repeating the memory incident.
Use the Rollout A′ procedure below for that untouched `prepared` manifest.

With the #605 fix, rollback-check reads the verified source prefix and tolerates a partial trailing
source frame without writing to that log; the later stopped `prepare` scan remains strict.

Rollback-check selects the projection reducer's position-page, mark-price, resolution, and custody
receipts from each account's first Baseline onward, unions their `(sequence, hash)` tuples, and
verifies the source prefix even when that set is empty. The prefix observer retains at most one
envelope per selected tuple, cloning only after membership succeeds; outer retained bytes scale
with selected payload bytes. Existing journal and recursive-reducer allocations are outside this
bound. A required receipt missing from the verified prefix still fails closed in the reducer.

Before fresh activation, archive a normally retired no-mutation manifest under the existing deploy
lock. Acquire the provisioned `~/.pe-deploy.lock` exactly as the driver does (`exec 9<"$DEPLOY_LOCK"` followed by
`flock -n 9`, with `DEPLOY_LOCK` naming that existing file). While holding the lock, re-check the
expected `activation_id`, `state == rolled_back`, and `no_financial_mutation == true`; refuse if
any differ. Rename `~/pe-financial-era.json` to the unique, previously absent
`~/pe-financial-era.<activation_id>.<utc>.rolled_back.json`, then `fsync` the parent directory as
in `scripts/deploy/generation_common.sh::atomic_manifest_json`, and only then release the lock.
A `rolled_back` manifest at the fixed path refuses forward activation because it requires a new
activation identity; the driver creates a fresh manifest only when that path is absent.

**Rollout A′ — archive an untouched `prepared` manifest with evidence.** This procedure retires
only the manifest; it requires proof that the failed driver never reached service stop or mutation.
Do not invoke the bound binary to obtain that proof.

1. Acquire the existing provisioned `~/.pe-deploy.lock` with the same acquisition as the driver and
   `generation_common.sh`: set `DEPLOY_LOCK="$HOME/.pe-deploy.lock"`, require that file to exist,
   then `exec 9<"$DEPLOY_LOCK"` and `flock -n 9`. Refuse on failure; never recreate the lock inode.
   Keep this lock through all checks, note creation, rename, and directory synchronization.
2. Read `~/pe-financial-era.json` under the lock. Verify the expected `activation_id`,
   `state == prepared`, `preparation` explicitly null, and no flag ending in `_intent`, `_adopted`,
   `_restored`, or `_completed` true. Verify `stop_invoked` is absent or false, `backup` absent or
   null, and no `financial-era-*-paper-state.db` backup exists in the driver's `SERVICE_ROOT`
   (normally `~/prediction-markets`). Confirm from the failed invocation's logs and the service's
   systemd history that the driver never stopped it: the current nonzero `MainPID` must equal the
   recorded pre-invocation `MainPID`, with the same systemd invocation. Verify the installed
   binary, config, and environment paths and SHA-256 values remain the recorded old artifacts
   (`old_artifact_sha256`, `old_config_sha256`, `old_environment_sha256`). Refuse if any check
   disagrees or its evidence is unavailable; `prepared` alone is insufficient.
3. Choose a unique UTC timestamp and the previously absent archive path
   `~/pe-financial-era.<activation_id>.<utc>.prepared-archived.json`. Write its previously absent
   sibling `<archive>.note.json` recording the retirement reason (the bound pre-#605 rollback-check
   memory incident), activation identity, check timestamp, original manifest SHA-256, checked state,
   all matching flags and their values, null preparation, backup absence and searched directory,
   stop evidence with before/current MainPID and systemd invocation, and installed artifact
   paths plus expected/observed hashes. Include the log/evidence references establishing the
   before values. Create the note with mode `0600`, flush it, and `fsync` its file before proceeding.
4. Rename the unchanged manifest to that archive path while still holding the lock. `fsync` the
   parent directory using the `os.open(parent, os.O_RDONLY | os.O_DIRECTORY)` / `os.fsync` /
   `os.close` pattern in `generation_common.sh::atomic_manifest_json`; synchronize the note's
   directory entry together with the rename. Preserve both files if any synchronization fails.
5. Only after synchronization succeeds, release the lock (`flock -u 9`, then `exec 9<&-`). Keep
   the archived manifest in `prepared` state and retain its evidence note. Proceed with the new
   release's build, staged release tree, SHA-bound rehearsal PASS, and fresh activation at the
   now-absent fixed manifest path, as after the normal `rolled_back` archive route.

Before Start, an unfinished rollback with durable `qualification_start_intent` must restore the
complete SQLite backup even when the main-file hash is unchanged: the reset can have committed
only into the write-ahead log. Restoration requires an inert service and verified archive, backup,
log, and installed-artifact identities. The driver records `local_restore_intent` before calling
`restore_sqlite_backup`, clears an obsolete `local_restore_skipped`, and certifies completion only
when the main equals the complete backup and both `-wal` and `-shm` are absent. An interrupted
replacement with equal main bytes but surviving sidecars re-enters that helper. Old skipped/restored
receipts alone cannot certify completion. Without Start intent, unchanged local state retains the
restore-skipped shortcut.

An evidenced already-resumed old service keeps its legitimate database and log suffix writes.
An inactive unit with an old-service start intent and changed database bytes or surviving sidecars
is ambiguous and fails closed; diagnose that resumption before recovery. Terminal `rolled_back`
manifests never restore again. If the service was active on entry, rollback restarts the still-installed,
#557-hash-verified pre-#545 binary; if it was inactive, it remains inactive.

For first financial activation, the stopped cross-store boundary remains necessary under the
existing contract. Compile, rehearse, and make private preparation copies beforehand; the driver
still takes its authoritative rollback backup and records the cross-store boundary while stopped.
The online ordinary-update census below removes an additional stop window while retaining the
same actual-boot validator. It does not provide a simultaneous live snapshot or guarantee startup
success.

After Start, retained pre-#545 version-2 continuation records survive the financial-era reset and
remain boot inputs of this generation. Every binary started against it after Start, including any
rollback target, must carry the pre-#545 version-2 continuation decoder (issue #584). The durable
`target_revision` in `/home/sean/pe-financial-era.json` is the first post-Start compatible revision.
Recovery binaries must be that revision or reviewed descendants that retain the decoder and satisfy
the later [rollback compatibility prerequisites](#rollback). A post-#565 artifact without the decoder
fails boot with `verify terminal pending …: missing field era`.

The driver invokes these early-dispatch service commands; they accept either `--name=value` or
`--name value` spellings:

```bash
pe-service <service.toml> --financial-era=prepare \
  --activation-manifest=/home/sean/pe-financial-era.json \
  --financial-config-rows=<driver-exported-financial15-rows.json>
pe-service <service.toml> --financial-era=start \
  --activation-manifest=/home/sean/pe-financial-era.json \
  --financial-config-rows=<driver-exported-financial15-rows.json>
pe-service <service.toml> --financial-era=rollback-check \
  --activation-manifest=/home/sean/pe-financial-era.json
```

`prepare` is read-only, `start` performs the idempotent local financial reset and synchronized Start,
and `rollback-check` reports whether a complete Start is already present. They dispatch before normal
client construction.

CI proves this cross-store boundary against PostgreSQL 16 with
[`test_legacy_to_financial_pg.sh`](../scripts/deploy/test_legacy_to_financial_pg.sh). The scenario
installs checked-in pre-545 schema fixtures pinned to commit `8ea29a9`, creates fresh local logs and
paper state, runs the production `pe-service --financial-era=prepare` and `start` owners via
`cargo run -p pe-service --all-features --bin pe-service --`, and passes the returned synchronized
Start receipt to `seed_financial_start` before applying the configuration migration. It retries every
transition boundary once, applies the live schema twice to the legacy `bigint` position shape, proves
whole quantities survive and fractional quantities round-trip, and requires the materialized and base
view counts to agree after forward refresh and rollback restoration. Both pull-request and post-merge
`main` CI therefore exercise the same legacy input.

The offline qualification command is separate from activation and constructs no network client:

```bash
pe-service --qualify \
  --paper-log <paper.log> --source-log <source_events.log> \
  --live-journal <live_journal.log> \
  --paper-state <paper_state.db> --seal-hash <qualification-seal-hash> \
  --output <qualification-report.json>
```

It emits canonical compact JSON plus one trailing newline and reports its BLAKE3 hash. Only a sealed
`Pass` under `_GLOSSARY.md` records paper-measurement evidence; it does not arm ordinary live mode.

### #565 open-continuation census before deployment

For the #545 activation route, the driver's persisted successful `preparation` is the first-swap
proof. Its `--financial-era=prepare` command refuses any open continuation. No standalone
`--validate-open-continuations` run is required for that route.

While the #545 activation is pending, a post-#545 binary is staged and rehearsed only. A successful
open-continuation census does not authorize a plain swap. The binary enters production through
`activate_financial_era.sh` after a rehearsal attempt passes from a fresh root on the exact merged,
hash-bound release tree.

For an ordinary compatible update after verified financial activation, the census is step 3's
checkpoint preparation, run by the staged binary while the service keeps running. It reads the open
continuation rows, then bounds the live source log, and validates each row with boot's validator
against the receipts it verified. Every frame a row references is synchronized before that row
commits, so the bound covers it; no database or log copy is made. Do not run the rehearsal itself
for this census: it rebinds migration paths and boots the service.

The census validates only the rows it read; rows committed later are validated at boot. A refusal
publishes no checkpoint and blocks replacement, without repairing rows or the log. After a successful
census, perform only the required restart; skip it if the exact desired binary already runs.

Record stdout, stderr, and the exit status. Success prints
`source checkpoint published offset=<offset> sequence=<sequence> hash=<hash> prefix_blake3=<digest> capture_unix_ms=<capture> published_unix_ms=<publication> validated=<count> receipts=<path>` and
exits zero.
A continuation validation failure exits nonzero with `open decision continuation <source_trade_id>: <cause>`;
it blocks the swap for diagnosis without repairing rows or fabricating dispositions. Normal boot
uses the same validator and logs `open decision continuations validated` with `open_rows=N` before
resuming any open row. This mandatory validation of actual current rows is the final continuation
gate before producers, serving requests, and the status writer; rows committed after preparation's
initial row read must pass it too. A boot-time validation failure is a startup error on stderr/journal (live
fan-out, the HTTP server, and the status writer have not started yet); the row stays intact and the
unit's `Restart=on-failure` policy repeats the failed start until the row is diagnosed. A `paper durability became uncertain` exit (for example after a failed risk-halt append)
repeats the same way until storage works; preserve the era and the pending rows and diagnose
storage. The ordinary [rollback](#rollback) to a pre-#565 binary is available only
before the first synchronized schema-3 reconciliation page. After that boundary, preserve all retained evidence and financial state
and use a binary retaining schema-3 page and V4 continuation compatibility plus any later durable
contracts below; never delete records or rewrite rows to make an older reader accept them.

**#588 compatibility boundary.** Before the first durable payload-2 read commitment (envelope
schema 2, appended by the poller before any bucket application), the first durable continuation-5
write and the first `history_only_bracket` disposition write, rollback still requires a reader
compatible with the existing financial era and schemas described here and in [Rollback](#rollback).
The earliest of those three writes requires a reader retaining the new versions and disposition;
recovery then follows the roll-forward route. A commitment or the disposition can cross this
boundary before any continuation-5 write (a corrected observation's commitment is durable even when
its read ends in a stale or no-copy disposition, and boot authenticates it). Preserve all old
source records, recorded effects, fences, financial records, and publication artifacts. See the
[canonical continuation and commitment contract](_GLOSSARY.md#continuation-and-commitment-compatibility-588).

**#641 full-history admission repair.** Deploy the request-bound change, bucket history repair,
and boot anchor proof check together. After verified financial activation, use step 3's
preparation-time open-continuation census, then the single required restart.
This repair does not create a new financial activation, state generation, table, event, config
key or migration marker.

Before accepting rollout, verify the running revision and record which old omitted-start anchors
were revalidated or excluded. Inspect the selected durable `position_anchors` proof against the
canonical reuse rule ([glossary](_GLOSSARY.md)): either all three original page-zero activity
requests (exclusive start zero, wire `start=1`, each walk's fixed end), as direct boot writes, or
a full `baseline_walk` with that evidence plus three tails, as every runtime bracket writes. An old
complete flag alone cannot justify reuse; failed or deferred boot validation leaves
that wallet excluded. Record activity and metadata request counts, actual validation duration,
total boot duration, and accepted and deferred wallet counts. Every revalidated old anchor performs
at least seven source requests (three activity walks and two position reads over both partitions)
before pagination. Full reads can take longer; retain the existing request/retry bounds without
a new timeout or fallback.

For recovery, preserve all retained evidence and financial state and use a compatible binary containing both the history repair
and boot-proof check. An older binary can decode the unchanged formats but resumes the defective
admission rules, so it is not an accepted recovery target. Do not reset state, clear fences,
recopy historical trades or perform another first financial activation. Existing completion
records and historical membership proof snapshots remain unchanged.

Required release evidence for the first-activation/ordinary-update distinction:

| Failure/recovery test | Required result |
|---|---|
| `FE-ROLLBACK-WAL-ONLY-10`, `FE-ROLLBACK-STALE-RECEIPTS-11` | Abrupt pre-Start WAL reset leaves the main hash unchanged; rollback restores backup bytes, original schema/content, and absent sidecars before old-reader-shaped SQL reopening. The shell fixture does not execute the installed old Rust binary. |
| `FE-ROLLBACK-RESTORE-RETRY-12`, `FE-ROLLBACK-RESUMED-WRITES-13` | Restore-receipt and replacement interruptions converge without duplicate archive restore/start; evidenced resumed writes survive; ambiguous resumption fails closed. |
| `FE-START-FORWARD-05` | A complete Start refuses rollback and preserves the append-only era. |
| `online_snapshot_does_not_cover_later_continuation` | A continuation added after the backup is absent from the private census and included by current-state validation. |
| `post_snapshot_invalid_continuation_blocks_boot_resume` | Invalid newer evidence fails current-state validation before continuation effects; pending rows remain intact for diagnosis and compatible recovery. |
| `offline_census_rejects_torn_source_copy_without_repair` | The actual census CLI rejects a torn copied frame without changing either input; recover by making fresh copies. |
| `post_snapshot_invalid_continuation_refuses_real_binary_boot` | Checkpoint preparation and the real binary's boot both refuse the altered continuation by ID; preparation publishes no checkpoint and nothing changes. |

The shell cases belong to `scripts/paper_reset/test_activate_financial_era.sh`; the snapshot/boot
cases belong to `crates/service/tests/scenario_bucket_commit.rs`, except the real-binary case in
`crates/service/tests/scenario_source_log_boot.rs`. Bind their passing results to the
exact reviewed release before deployment. A passing census never substitutes for boot
validation or the first financial Start procedure.

## #770 successive financial era (paper P&L reset)

This is the separately authorized reset inside an existing generation. It archives the current
Supabase `paper_fills`, `settled_markets`, `paper_positions`, `paper_bankroll` and
`fill_market_snapshots`, resets the local financial book, and appends a successor
`QualificationStarted`. Decisions, anchors, fences, structural membership, first-entry history and
all three logs carry over. Historical ranker statistics remain. Qualification and membership retain
the generation's first Start and its existing seal; the successor re-pins no members and creates no
seal or report. The contracts are owned by the
[glossary](_GLOSSARY.md#paper-qualification-measurement--quantified) and
[retention policy](_GLOSSARY.md#paper-source-retention-release-2).

**Consent and scheduling.** The owner chose paper on schedule, reset later. Complete #757's VPS
paper-mode cutover before this reset; the archive includes every trade before this later transition,
including new-rule trades. Obtain explicit owner consent for the capture stop, fresh bankroll,
acceptance of the rehearsal PASS and measured timings, and production stop. Neither this runbook nor
a driver invocation grants any of those consents. Select the configured `bankroll_usd` as the default
baseline and pass it explicitly as `--fresh-bankroll`; it must equal the effective reviewed target
config, including environment overrides. Live accounts must remain requested/effective `off` and
unarmed; the driver only observes them and never changes their modes.

Schedule the stop window away from UTC midnight. `start_unix` is chosen once when the manifest is
created and remains fixed on retry. Before its first following UTC midnight, risk uses the new
starting bankroll baseline; from that cutoff it requires a new-era mark. If the window crosses
midnight, admission fails closed with `MarkMissing` until normal poller catch-up writes that mark.
The new bankroll also becomes the basis for the glossary's
[cash floor](_GLOSSARY.md#cash-fraction-sizing) and
[absolute-loss policy](_GLOSSARY.md#drawdown-policy).

### Quiesced capture and successor rehearsal

The harness consumes a caller-supplied capture and captures nothing from production. Under the
deploy lock and the [Procedure](#procedure)'s ownership, stop and census rules, measure the consented
stop, prove quiescence, and make a sparse copy of the checkpointed SQLite main and all three logs.
Keep the complete retention inventory together: authority, dense receipts, pins in the source log,
committed feed files, checkpoint manifest and invalidation companions, and any captured history
input. Export the matching authority rows in a read-only repeatable-read transaction while the
service is inert. Record the capture's stop/restart duration separately from transfer and rehearsal.
Restart through fresh clearance, then re-prove ownership; preserve the original capture unchanged.

The authority CSVs include the current paper tables and their archives, all raw `service_config`
rows, `accounts`, `service_watchlist`, `service_runtime`, `ranking_batches` and `ranking_entries`.
Never export `account_credentials`. Keep their exact export columns; materialized views are refreshed
locally.

The capture directory contains `capture.json`, `copied.sha256`, `state/`, `authority/*.csv`,
`pe-financial-era.json` (the verified predecessor) and `pe-activation.json` (#557). Inventory every
regular file except `copied.sha256` itself with relative-path SHA-256 entries. Symlinks, an
incomplete inventory, changed bytes and SQLite `-wal` or `-shm` files refuse the harness. Include
the installed-old binary, config, unit policy and secret-free normalized environment template in
that inventory. The template retains non-secret assignments and uses placeholders for private
credentials; never transfer production secrets. Record original environment SHA-256, template
SHA-256 and every path, endpoint and credential substitution in a transformation receipt.

`capture.json` has `kind: successor-capture-v1`, `quiesced: true`, `old_tuple` and
`environment_transformations`. `old_tuple` binds `binary_sha256`, `config_sha256`,
`environment_sha256` (the original installed file), `environment_template_sha256` and
`unit_policy_sha256`. The separate unit-policy JSON supplies `KillSignal` and `TimeoutStopSec` from
the captured installed unit. The installed-old inputs are distinct from the reviewed target tuple:
pre-transition boot and rollback use old; adoption uses target.

Run the reviewed tree's harness on a fresh isolated root:

```bash
scripts/deploy/rehearsal_successor.sh \
  --capture <quiesced-capture-directory> \
  --run-root <fresh-private-run-directory> \
  --target-binary <reviewed-pe-service> \
  --target-config <reviewed-service.toml> \
  --target-environment <reviewed-production-env> \
  --old-binary <captured-installed-pe-service> \
  --old-config <captured-installed-service.toml> \
  --old-environment <captured-secret-free-env-template> \
  --old-unit-policy <captured-unit-policy.json> \
  --fresh-bankroll <approved-configured-bankroll>
```

The same inputs with `--dry-run` print the input and evidence contracts without running the
rehearsal. Optional `--pg-port`, `--http-port`, `--service-port` and `--postgrest-port` select distinct
private ports. Before launching either tuple, the harness checks the SQLite copy against the export:
predecessor Start, Prepared cursor, financial rows, cash and holdings. A mismatch refuses before
transition. The old binary's boot and the successor preflight validate the paper chain and
membership.

It sparsely clones the validated base, rebinds migration paths only in the private copy through the
existing `--update-paper-migration-paths` owner, and uses a private loopback PostgreSQL and PostgREST
authority loaded from the capture's export, with freshly minted local keys. Bootstrap without prior
PASS is allowed only under testing mode after isolated paths, loopback HTTP/SQL endpoints and local
credentials are proved. Production has no PASS bypass. A `systemctl` shim forwards the real driver
to a private user unit: census, disable/stop, clearance and activation checks run against real
processes. `verify_installed_unit_owner` retains its testing-mode skip because it needs the
production credential directory/environment; the evidence explicitly says
`ownership_proof: skipped: testing mode`. Production still requires that proof before its stop.

Readiness needs a successful venue poll, and the `verified` status proof needs the activity
websocket on (`source_health` is published only then; its address is fixed in the binary). The dev
box shares Forge's public address, and the venue rate-limits Forge's request API, so keep the
websocket on and pass `--venue-url http://127.0.0.1:28009`, a loopback endpoint that answers every
request with an empty JSON list. The harness points the private environments'
`PE_POLYMARKET_BASE_URL`, `PE_GAMMA_BASE_URL` and `PE_POLYMARKET_CLOB_BASE_URL` at it and records the
substitution in each branch's transformation receipt. Do not edit the venue addresses into either
environment input: the evidence binds the target environment's hash, and activation compares it with
the reviewed production file.

```bash
python3 -c 'import http.server as h
class S(h.BaseHTTPRequestHandler):
    def do_GET(self): self.send_response(200); self.send_header("Content-Type","application/json"); self.send_header("Content-Length","2"); self.end_headers(); self.wfile.write(b"[]")
    def log_message(self,*a): pass
h.ThreadingHTTPServer(("127.0.0.1",28009),S).serve_forever()'
```

The forward clone exercises `prepared → guarded → archive → Start → seed → adopt → started →
verified`, interrupted at guarded and before producers start. Before starting producers it checks
the fresh authority's empty detail tables, new Start/bankroll and null Prepared cursor, archive
counts against the guarded census, and unchanged predecessor archives. The forward unit is stopped
before the rollback clone starts, keeping the unrestricted census meaningful.

The rollback clone keeps the exact target bytes. After its remote archive commits, the harness
holds the paper writer's existing exclusive lock: Start commits the local reset, then fails opening
the writer. The harness requires the expected local Start identity and writer-lock error. With the
lock released and cached status deliberately stale, rollback must certify exact remote row-set
restoration and SQLite backup-byte equality with absent sidecars while inert. It then reinstates the
predecessor, resumes the old service and succeeds with a fresh transition id through `verified`.

PASS prints `SUCCESSOR_REHEARSAL_PASS` and writes `<run-root>/evidence.json` with kind
`successor-rehearsal-evidence-v1`, binding `<run-root>/result.json` by SHA-256. The result binds
original old/target identities separately from normalized copy identities and transformations,
generation, predecessor manifest SHA-256 and Start, capture inventory, execution closure, stop
policy, PASS rows and phase timings. Preserve both JSON files and branch logs. The driver's closure
owner is `scripts/deploy/generation_common.sh::successor_harness_bundle_digest`: it covers the
harness, activation driver, sourced helper, census helper and SQL files. Changing any of those
bytes invalidates the evidence. The original old tuple must match production's ownership-verified
installed binary/config/environment before the production stop; a regression capture of another
installed tuple cannot satisfy that gate.

The PASS rows do not observe boot membership, seal suppression or the retention pause. Record
them from the forward unit's journal alongside the rehearsal: the first `pe-service listening`
wallet list after Start equals the pre-transition boot's, no `qualification seal started` line
appears, and after the first hourly tick the `source retention` line's `skip_reason` is not
`unsealed_start`.

For the local historical regression bundle, preserve the unprimed snapshot separately. Prime only
a private copy with a retention-capable old tuple under private authority through a retention
advance, then stop, prove quiescence, export that progressed authority and regenerate the inventory
and consistency proof. Record that priming tuple as installed-old. An earlier binary unable to boot
a retained log cannot be its rollback tuple. Regression PASS alone does not authorize production.

### Stage and activate

Stage the reviewed binary, complete target config/environment, full execution closure and bound
PASS result on the production host. Keep the result's absolute `manifest_path` resolvable and its
bytes unchanged. Verify staged revision/BLAKE3 and file hashes before entry; do not replace installed
artifacts by hand. The installed current binary/config/environment are rollback authority, even
after an ordinary redeploy; #557 remains only generation identity, not the successor's old artifact
hash authority. The Financial15 read-only helper checks callable signatures/grants, absence of
retired overloads, account-read privileges, role attributes and bankroll Start columns before stop,
before Start and on roll-forward.

Successor mode exports every raw `service_config` row. Rust partitions optional
`risk_halt_release_hash` through the existing incident-control owner, then parses Financial15 and
hashes the economic rows. Absent or valid incident control does not change that hash; malformed,
duplicate or wrong-type incident rows warn and are ignored under that owner's policy. They cannot
release a halt during these offline commands. Retired economic keys, including `fill_mode` and
`polymarket_fee_rate`, and unknown keys refuse. The optional Kelly override retains its runtime
parsing policy; the shell maintains no second key allowlist.

Record the SHA-256 of the fixed **verified predecessor** manifest before entry. Run from the exact
staged release tree, with the admin URL loaded without exposing it in argv or shell tracing:

```bash
read -r SUPABASE_DB_URL < <mode-0600-session-pooler-url-file> && export SUPABASE_DB_URL
scripts/paper_reset/activate_financial_era.sh \
  --target-binary <reviewed-pe-service> \
  --target-config <reviewed-service.toml> \
  --target-environment <reviewed-production-env> \
  --paper-log <active-generation-paper.log> \
  --source-log <active-generation-source_events.log> \
  --live-journal <active-generation-live_journal.log> \
  --paper-state <active-generation-paper_state.db> \
  --fresh-bankroll <approved-configured-bankroll> \
  --rehearsal-evidence <successor-evidence.json> \
  --successor-of <verified-predecessor-manifest-sha256>
```

Supply neither `--membership-json` nor `--ranking-batch-id`; either flag refuses in successor mode.
The Start carries `membership: []`, the predecessor's batch and an empty-set proof binding.
First-era mode still requires nonempty membership and a supplied batch. Successor version fields
are checked against the compiled schema, financial-semantic and Start-parser owners; the Start
envelope retains its paper-log schema.

Under the provisioned deploy lock, a fresh entry verifies predecessor identity/latest Start,
generation seal, guards, target and PASS bindings, and transition freshness. It generates
`era-<UTC yyyymmddThhmmssZ>` once, refuses used Start ids, archive stamps, retired-manifest and
backup collisions, and durably copies the predecessor to
`/home/sean/pe-financial-era.<predecessor-id>.verified.json`. An identical existing copy is accepted;
a conflicting copy refuses. It atomically replaces `/home/sean/pe-financial-era.json` with the
complete `prepared` successor manifest, preserving continuous authority. The transition id is the
archive stamp and successor activation id; `generation_activation_id` keeps #557 identity separate.

Before stop, production ownership proof and serving census permit only the unit's verified MainPID.
The driver checks a privileged authority account census separately from cached `status.json`, both
before and after stop; every requested/effective account mode must be `off`. It records stop intent,
disables and stops, proves disabled/inactive, MainPID zero and old-PID exit, then clears a fresh
unrestricted census. Every stopped resume and the interval immediately before enable/start repeat
clearance; old receipts grant none. A stray or uninspectable process refuses before backup, reset or
artifact mutation. An already-running target is accepted only after fresh ownership and census.

Successor `--financial-era=preflight` is a short local check: it reads the small paper log, durable
local state/live journal, target config and cached posture, but **does not rebuild the source log**
(`crates/service/src/qualification.rs:5671`). The shared guards refuse active risk halts, active feed
incidents, any live-journal record, durable dispatch seeds, open decisions or invalid/unmatched
Prepared/Final work. Version, bankroll, predecessor and generation-seal mismatches also refuse.
The driver repeats preflight immediately after stopping, before the backup.

The stopped driver takes and integrity-checks the complete backup
`/home/sean/prediction-markets/financial-era-<transition-id>-paper-state.db`, records remote census
and immutable log hashes, then calls read-only `prepare`. Preparation rebuilds the source index
with `SourceReceiptIndex::replay`, authenticating retention authority, durable receipts, pins and
retained window, and binds its verified tail. Thus damaged retained source evidence refuses at
prepare **after stop and backup, before any archive/reset**. Start fully recomputes preparation,
including another rebuild; changed evidence refuses before the local reset or append. Rollback-check
with a preparation also rebuilds for continuity. No preflight source-rebuild timing is implied.

From `guarded`, remote archive/reset runs under the transition id, followed by local reset and the
synced successor Start. After Start, the driver records `skipped: successor` receipts for the
first-era paper schema, live schema and #545 config migration, seeds the new authority Start,
refreshes `wallet_live_stats_mv`, adopts the hash-bound artifacts after cleared census, enables and
starts once, records `started`, and exits. Run the **same command a second time** to reach `verified`.
Fresh status and readiness must already pass; there is no driver wait/soak. If incomplete, retain
the manifest and rerun. New-era fills and legitimate membership maintenance are allowed meanwhile.

### Resume, rollback and verification

Forward resume accepts `prepared`, `guarded` or `started` with the same predecessor, paths,
bankroll and target identities; reuse the original `--successor-of` hash and persisted transition id
and timestamp. An interrupted `rolling_back` resumes only with the same command plus
`--rollback-before-start`; forward entry refuses until rollback and predecessor reinstatement
complete. Never remove the fixed manifest or manually advance it. A resumed stop that already
disabled the unit skips the pre-stop early warnings, and rollback re-enables an old unit that is
still running but was disabled.

Successor rollback-check preserves `complete_start` and adds
`start_state: absent | partial | complete`. Once the manifest holds a preparation it also returns
`source_continuity: {authenticated: true, anchor: {sequence, hash, end_offset}}`; the anchor is the
preparation's source prefix (`crates/service/src/qualification.rs:6262`). A broken anchor fails the
command. Only stopped pre-Start recovery may repair a torn paper append against that trusted prefix.
A complete expected Start is idempotent and always forces roll-forward, even when shell state or
status lags. A different latest Start conflicts. Successor pre-Start rollback uses durable evidence
and does not require a fresh cached live-status sample.

Rollback first reconciles any remote archive intent with its durable stamp. Before reinstating the
predecessor it accepts only one of these certified outcomes:

- **No financial mutation:** `no_financial_mutation: true`, no archive stamp, no local reset or
  successor Start, latest Start still predecessor, and original installed authority preserved.
  Archive and backup artifacts are unnecessary when the refusal happened before they existed.
- **Archive committed:** exact restored remote row sets, local backup bytes and absent SQLite
  sidecars are certified while inert; the predecessor remains latest. The restore receipt is
  persisted before the old service resumes.

If preparation/guarded source evidence exists, resumed rollback and reinstatement authenticate its
anchor through the retention-aware index. Paper/live prefix checks remain byte-based; raw source
byte equality is used only while stopped and immutable. Legitimate old-service fills, settlements
and retention advances after an evidenced restart are preserved; the running book need not equal
its backup. A certified no-mutation rollback that never reached guarded needs no manufactured source
binding. The next attempt's stopped preparation verifies the current source before financial
mutation.

The driver copies the failed manifest to
`/home/sean/pe-financial-era.<transition-id>.rolled_back.json` and atomically reinstates the saved
verified predecessor. Interrupted retirement/reinstatement resumes through the same rollback
command. A subsequent forward invocation with that predecessor hash creates a **new** transition id;
the rolled-back id is never reused.

`verified` proves installed and local/remote Start identity, fresh authoritative paper status and
applied hot hash, healthy required producers/critical owners, live off/unarmed with no dispatch
work, and one successful ready response. It takes a coherent observation per store and independently
derives cash from the new Start bankroll minus fill principal/fees plus settlement credits, with
aggregate-per-outcome rounding. It reconstructs net quantities from financial fills and compares
physical position rows, including rows retained after settlement. Each cursor must equal that
store's maximum fill/settlement Prepared sequence, or null when empty, with financial rows after
the latest Start. The shipped conservation helper checks those sequence bounds and the maximum;
it does not match each store row to an authenticated Prepared receipt in the paper log. Authority
progress may lead the local projection; cross-store simultaneous equality is not required.
Projection convergence requires the status token to equal
`service_runtime.updated_at` and the applied/status count to equal `service_watchlist` rows.
Retention-aware source continuity and paper/live prefixes must pass. Neither manifest membership
nor `max(batch_id)` is compared (`verified_ranking_membership: skipped: successor`).

After the materialized-view refresh and a site reload, confirm that paper
P&L/trades contain only the current era; new-era trades may already appear. Historical ranking
statistics remain. This dashboard confirmation is an operator check, not a driver PASS field.

**Recovery-required.** Inactive/failed activation, nonzero `ExecMainStatus` (including status 78),
unknown unit outcomes, or interrupted enable/start require diagnosis from the unit journal and
durable receipts before retry. The driver attempts to normalize a failed start to disabled/stopped,
certifies clearance only after its stop proof passes, and emits `recovery-required`. A failed unit
stays `failed` after `systemctl stop`, and the
stop proof requires `inactive`, so a rerun refuses instead of restarting a status-78 binary. Record
the outcome as in [O2](#o2--deployment), preserving retention authority, receipts, pins, feed files
and checkpoint companions, then `systemctl reset-failed pe-service` and rerun the same command.
Never enable manually or advance the manifest to bypass it.
Before complete Start, use the certified rollback route. After complete Start, preserve the era and
fix forward with a compatible reader: an older one-Start reader is no rollback target. Keep all
archives, manifests and backups.

**Stop timings.** Retain every stderr line shaped
`financial-era timing phase=<phase> elapsed_ns=<duration> result=<exit-status>`.
The shipped component phases are `preflight`, `prepare`, `start`, `rollback-check`, `sqlite_backup`,
`sqlite_integrity`, `hashing` and `authority`. Distinguish each repeated invocation; source rebuilds
are inside prepare, non-idempotent Start and preparation-bearing rollback-check, not preflight.
The harness records branch invocation timings and stop-phase durations through readiness in
`timings.tsv` and `stop-durations.tsv`, bound in PASS evidence. Report stop/census, retained
verification, backup/integrity, hashing, authority calls and boot-to-ready separately, including any
unattributed time; component lines do not cover every driver helper. Give host/storage differences
and measured transfer time as diagnostics. Dev-host timings are not a bound on VPS downtime. The
owner reviews this breakdown and accepts the PASS before consenting to production reset.

## Facts

| item | value |
|---|---|
| VPS | `82.22.32.225`, user `sean` (`ssh -i ~/.ssh/id_personal sean@82.22.32.225` — never root) |
| unit | systemd **system** unit `pe-service` (`/etc/systemd/system/pe-service.service` + drop-in `pe-service.service.d/age-identity.conf`); `WantedBy=multi-user.target`, `Restart=on-failure`, `RestartUSec=10s`, `KillSignal=2` (SIGINT — the binary's cooperative-stop signal: accepted controls drain, started reconciliation operations are cancelled and their undisposed obligations are rebuilt at the next boot, issue #599). Start/stop/restart need root: run [`scripts/vps_grant_pe_service_sudo.sh`](../scripts/vps_grant_pe_service_sudo.sh) once as root to grant the deploy user passwordless, command-scoped `systemctl` control of the pe-service and pe-site units (verified with `sudo -n -l`); until then use `ssh -t … 'sudo systemctl restart pe-service'` |
| binary path | `ExecStart` runs `/home/sean/prediction-markets/target/release/pe-service smoke-test/service.toml` with `EnvironmentFile=/home/sean/prediction-markets/.env` and `WorkingDirectory=/home/sean/prediction-markets`; environment contents use data-file semantics and are never shell-sourced |
| backup convention | before the swap: `cp -p target/release/pe-service target/release/pe-service.bak-<prior-sha12>` (hash-named, once-only) |
| env | `.env` on the VPS (REST URL plus both credential identities: publishable/anon-class `PE_SUPABASE_ANON_KEY` and secret/service-role-class `PE_SUPABASE_SECRET_KEY`; **no** `SUPABASE_DB_URL` there). The #545 rehearsal derives its publishable-only file from this reviewed production target and never installs the derivative. `PE_SUPABASE_AUTHORITATIVE` defaults to `false` but must be `true` in the #545 production target. `PE_` booleans must be `true`/`false`, never `1`/`0` (figment rejects ints → restart loop). Websocket knobs live there too (`PE_POLYMARKET_ACTIVITY_WS_ENABLED`, `PE_SOURCE_EVENT_LOG_PATH`, `PE_COPY_LATENCY_BUDGET_SECS`) |
| build box | the VPS has no cargo — build on the dev box and `scp`. Release-like builds derive the full revision directly from the checked-out Git object and reject a dirty, unknown, or invalid checkout; no environment override is accepted. Dev/test builds use the explicit `dev-dirty` sentinel when needed. |
| logs | `journalctl -u pe-service -f` (Tier-1 prod check; `-o json --all` gives one JSON object per record); no log files; `status.json` in the working directory |
| network | `eth0` MTU is 1400, set by the owner through `netplan set --origin-hint 99-zz-pe-mtu ethernets.eth0.mtu=1400` (file `/etc/netplan/99-zz-pe-mtu.yaml`) plus the live `ip link set`. Without it, new TLS connections to the Supabase API, Polymarket's order and data APIs and GitHub stalled 3.1 s or 6.4 s or timed out unless the far side sent smaller TCP segments (measured and applied 2026-11-23, reboot-tested: [#894](https://github.com/sppburke/prediction-markets/issues/894)). After a reboot `ip -o link show eth0` must show 1400. Undo: `sudo sh -c 'rm -f /etc/netplan/99-zz-pe-mtu.yaml && netplan generate && ip link set dev eth0 mtu 1500'` |

## Topology (#546)

One `pe-service` process on the VPS runs **three coequal activity-websocket readers** over the same
endpoint and **one coordinator** that owns the source event log; there is no per-reader unit, no Forge
activity reader, and no cross-host failover. A VPS reboot stops all three readers until the enabled
unit starts the process again. Forge's independent ranking loop (`pe-rank-loop`,
[`26-…RUNBOOK.md`](26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md) "Continuous Forge supervisor",
[`deploy/systemd/README.md`](../deploy/systemd/README.md)) is not in the copy path: its reboot pauses
new ranking publication only.

## Logs and watchdog (#885)

**One log copy per host.** Every process on Forge and the VPS logs to journald only. Read it with
`journalctl -o json --all`: one JSON object per record, and `--all` keeps fields over 4096 bytes.

- Both hosts: `/etc/systemd/journald.conf.d/50-pe-logs.conf` holds `[Journal]`, `ForwardToSyslog=no`,
  `MaxRetentionSec=14day` and `MaxFileSec=1day`. journald deletes an archived file once its first entry is older than
  `MaxRetentionSec` and never deletes the active file (systemd `journal-vacuum.c`), so daily files keep 13 to 14 days
  instead of dropping a weeks-long file at once (journald.conf(5), `MaxFileSec=`). The size caps still apply. rsyslog is
  disabled and its `/var/log/syslog*`, `auth.log*` and `kern.log*` files are removed.
- Both hosts: `/etc/systemd/journald.conf.d/syslog.conf` is a symlink to `/dev/null`. It disables the rsyslog
  package's `/usr/lib/systemd/journald.conf.d/syslog.conf`, whose `ForwardToSyslog=yes` sorts after `50-pe-logs.conf`
  and would otherwise win (journald.conf(5)). `systemd-analyze cat-config systemd/journald.conf` shows the result.
- VPS nginx: `/etc/nginx/nginx.conf` sends `error_log` and `access_log` to `syslog:server=unix:/dev/log`, so both
  appear in `journalctl -u nginx`.
- pe-service writes no log files; `jsonl_log_path` is accepted but unused.

**Watchdog.** Hermes on merlin runs `scripts/pe_watchdog.py` every minute as a `--no-agent` job whose output goes to
Telegram (empty output is silent).

- It messages only for a problem, when that problem clears, for a single event, or for a requested test line: no daily
  or routine status (owner, 2026-11-18). A planned `flag_stop` is silent; if the loop stays stopped, the no-new-batch
  alert ([`watchdog_late_batch`](_GLOSSARY.md#watchdog_late_batch)) still fires.
- pe-service rereads its settings and its live accounts from Supabase every 30 s. After a failed settings read it keeps
  its last settings; failed accounts or credential-metadata reads block staging new live dispatch seeds, and a failed
  accounts control read also pauses pending targets. A single failed read sends no message by itself;
  [`watchdog_config_reads`](_GLOSSARY.md#watchdog_config_reads) says when failed reads are a problem, when that ends,
  and which stale-snapshot warnings can still follow. A `best-effort owner degraded` warning within 2 minutes after
  `shutdown signal received` is part of a coordinated stop and is silent too.
- pe-service answers `/health/ready` with 503 while fewer than two of its live trade-feed connections are receiving
  trades. That also happens whenever Polymarket pauses trading, for example during its announced trading-engine
  restarts, and while REST polling is healthy copying continues through the REST backstop at its configured
  [wait between rounds](_GLOSSARY.md#trade_poll_interval_secs). So a not-ready episode whose answers list only
  `activity_ws_unavailable` or `activity_ws_redundancy_degraded` stays silent until it has lasted
  [`watchdog_feed_quiet_window`](_GLOSSARY.md#watchdog_feed_quiet_window); any other reason, a mix of reasons, an
  unreadable reply or no reply is a problem at the second consecutive check. The message names the reasons in plain
  words and the time of the episode's first not-ready answer.
- pe-service logs a signal it skips over an unusable order book only at INFO (`price-impact book unusable: …`). Each
  such record is one message, except for an empty ask book, a normal market state. Every run also times a new
  connection from the VPS to Polymarket's order service and its data service, and
  [`watchdog_slow_connect`](_GLOSSARY.md#watchdog_slow_connect) says when slow or failing ones are a problem. Nothing
  messaged about either during the 2026-11-23 network fault
  ([#894](https://github.com/sppburke/prediction-markets/issues/894)).
- pe-service's warnings that Polymarket refused a request are counted instead of messaged one by one;
  [`watchdog_venue_refusals`](_GLOSSARY.md#watchdog_venue_refusals) says which ones, when many of them are a problem and
  when it ends. Every other warning keeps its existing handling.
- Linux logs at information level that it reset a USB device. Each such kernel record on Forge is one message naming
  the drive by its USB port (`FORGE_DRIVES` in the script; change it when a drive moves), or only the port when it is
  neither drive's.
- Files on merlin: the script at `~/.hermes/scripts/pe_watchdog.py`; config `~/.config/pe-watchdog/watchdog.env`
  (mode 0600: `PE_SUPABASE_URL`, `PE_SUPABASE_ANON_KEY`, `PE_HEALTH_URL`); state
  `~/.local/state/pe-watchdog/state.json`; the host keys for `forge.tail72525f.ts.net` and `82.22.32.225` in
  `~/.ssh/known_hosts`, copied from a machine that already trusts them; and, only between an install and the next run,
  `~/.config/pe-watchdog/reset-health-episode`.
- Install a new script version (also after a rollback). Nothing is left to do when the installed file has the new
  sha256, the job is not paused, the flag of step 3 is gone and the state's `last_batch` carries `usual_gap_h`.
  Otherwise these steps, from the first one again after an interruption:
  1. If the installed file is not the new one, copy it to `pe_watchdog.py.bak-<first 8 digits of its sha256>` beside it.
  2. `hermes cron pause <job>`. A minute later `pgrep -f '.hermes/scripts/pe_watchdog.py'` prints nothing (each Hermes
     run starts a child process that opens the installed file; no manual `hermes cron run` meanwhile) and the state shows
     `not_ready` 0 and no open problem (a refusals problem left over from a rollback does not count). If the state shows
     anything else, remove the flag if it is there, resume the job and install later.
  3. `touch ~/.config/pe-watchdog/reset-health-episode`, copy the new file to a temporary name beside the installed one
     and `mv -T` it into place. Its sha256 must equal the new file's, and
     `python3 ~/.hermes/scripts/pe_watchdog.py --dry-run` (it neither writes state nor removes the flag) must succeed.
  4. `hermes cron resume <job>`. The next scheduled run must remove the flag and send nothing without a reason. It drops
     any readiness-episode keys and any connection samples, refusals and open problems about either that an earlier
     version left in the state. The state's `last_batch` must then carry `usual_gap_h`
     ([`watchdog_late_batch`](_GLOSSARY.md#watchdog_late_batch)); a run whose batch read failed leaves an earlier
     version's `last_batch` unchecked, so wait for one whose read succeeds, and roll back if none does within 15
     minutes.

  Rollback, also when a check fails: with the job paused and no run left as in step 2, copy the backup of step 1 to a
  temporary name and `mv -T` it into place, remove the flag if it is still there, and resume the job. The previous version
  keeps counting with the same `not_ready` key and sends no all-clear for an open problem it does not know.
- Reads, and nothing else: `ssh pi@forge.tail72525f.ts.net` and `ssh -i ~/.ssh/id_personal sean@82.22.32.225`, each
  running `journalctl --all -o json --no-pager --after-cursor=<stored cursor>` then `systemctl [--user] is-active` for
  the watched units; a second VPS login that runs `curl` once against `https://clob.polymarket.com/` and once against
  `https://data-api.polymarket.com/` and discards the bodies; plus `/health/ready` and the newest `ranking_batches` rows
  ([`watchdog_late_batch`](_GLOSSARY.md#watchdog_late_batch)).
  merlin keeps the owner's full access to both hosts (owner decision, 2026-11-17).
- Test: `python3 ~/.hermes/scripts/pe_watchdog.py --dry-run`; `touch ~/.config/pe-watchdog/send-test-alert` sends a
  test line on the next run.
- Pause with `hermes cron pause <job>`. To remove it, run `hermes cron remove <job>` and delete the files above.
- **Daily missed-copy watchdog (#821, #918).** The separate Hermes job `pe-watchdog-copies` uses
  [`watchdog_missed_copies`](_GLOSSARY.md#watchdog_missed_copies) for the schedule, audit day D and read bounds.
  It reconstructs structural followed membership from the verified active generation's durable `paper.log`,
  checking the activation manifest and the financial-era manifest's `state`, `activation_id` and
  `generation_activation_id` before and after the server and Supabase reads, and the Supabase watchlist
  on both sides of the log read. It compares public first BUYs per wallet and market while followed, leaving out
  combo (parlay) trades, which pe-service never copies, with Supabase paper BUY
  fills and indexed, read-only `paper_state.db` decisions. A first BUY in a 15-minute market is copied,
  refused with a recorded reason, missed, or unresolved; an ambiguous admission/removal second without evidence,
  unknown recurrence, or an in-scope service copy without a public buy makes the day UNVERIFIED. A returned
  market without a series recurrence is non-15-minute unless either Gamma's or the public trade's slug contains
  "15m"; a market not returned is unknown. Live-only fences (removal from live copying without a structural
  membership change) count as followed: a trade during a fence with no recorded refusal is reported as missed
  and investigated against the fence record by hand.
  It writes the full report atomically every run and messages only for NOT CLEAN, UNVERIFIED, or skipped dates
  (unverified coverage gaps, even on a CLEAN day); the message names D, the verdict, the report path, every
  identified miss with its wallet, market slug and condition ID, CT trade time, transaction hash, outcome,
  price and size, and any incomplete-input reasons. UNVERIFIED findings are partial. An unexpected crash
  exits non-zero for Hermes' failure notice; a completed watchdog run exits 0 even when it alerts.
  No automatic backfill: investigate a gap with `--report --day D`.
  The per-minute watchdog is unchanged. #821 closes after seven distinct, consecutive CLEAN reports with no gap,
  each cited on the issue.

  Files on merlin: `~/.hermes/scripts/missed_copy_check.py`, shared
  `~/.config/pe-watchdog/watchdog.env` (the Supabase URL and anon key), shared trusted VPS host key in
  `~/.ssh/known_hosts` and SSH identity `~/.ssh/id_personal`, and
  `~/.local/state/pe-watchdog/missed-copies/` containing `first-day` and `<D>.md` reports.
  Install after merge and green `main` CI:
  1. Stage the merged file at `~/pe-watchdog-install-<sha8>/missed_copy_check.py` outside `.hermes/scripts/`,
     check its sha256, copy it to a temporary name beside the target, and `mv -T` it into
     `~/.hermes/scripts/missed_copy_check.py`. The installed sha256 must equal the merged file's. Create the report
     folder and write the glossary's first expected day into its `first-day` file.
  2. Using Hermes' interpreter (`~/.hermes/tools/python-3.14.9+20261021-linux-arm64/bin/python3`, with
     `libzstd.so.1` and `zoneinfo`), run the installed script with `--report --day 2026-12-08` and
     `--report --day 2026-12-09`. Each must exit 0 with CLEAN on the first line and copied counts of 73 and 184,
     respectively; `--report` never writes a daily watchdog report.
  3. Tell the owner before the delivery check. Create three temporary one-shot Hermes jobs with
     `--no-agent --deliver telegram`: (a) a script printing a labeled TEST alert built from a fixture using
     the checker's own `format_alert`, longer than 4,096 characters, whose complete evidence must reach the owner;
     (b) a script exiting non-zero, whose failure notice must reach the owner; (c) a script with successful empty
     output, which must send nothing (`hermes cron runs` shows it ok). Confirm all three outcomes before proceeding;
     remove the test jobs and scripts afterwards.
  4. Create the scheduled job:
     `hermes cron create "7 8 * * *" --name pe-watchdog-copies --script missed_copy_check.py --no-agent --deliver telegram --timezone America/Chicago --catch-up on`.
     `hermes cron list` must show exactly one such job and the next run at the scheduled slot. Confirm the first
     scheduled run on 2026-12-11 leaves the report for the first expected day and alerts only for a problem or gap;
     the per-minute watchdog keeps running. Hermes runs due jobs in parallel on merlin (both
     `cron.max_parallel_jobs` and `HERMES_CRON_MAX_PARALLEL` unset when checked 2026-12-10) and allows a script
     an hour; a missed slot runs once on return (`--catch-up on`). The reviewed check took about 35 s and 450 MB
     on the dev box on 2026-12-09; merlin had 14 GB available at the install-plan check.

  Pause with `hermes cron pause <job>`. Roll back with `hermes cron remove <job>` and delete only
  `~/.hermes/scripts/missed_copy_check.py`; nothing else depends on it.

Rollback of the log settings: delete `50-pe-logs.conf` and the `syslog.conf` symlink, then `systemctl restart
systemd-journald` (stdout streams survive a restart); `systemctl enable --now rsyslog`; restore the two nginx lines,
`nginx -t`, reload nginx.

## #705 paper financial-semantic-2 cutover

This release changes paper measurement, not the ordinary-live price or admission contract. It does
not change whether live can be switched on. In the pre-live-control binary, the legacy evaluator
still requires a passing qualification report; after the owner-commanded live-control change,
the owner's requested mode alone controls arming. This paper change may deploy before or with
that change. This section adds no arming instruction.

Under the deployment lock, stop intake and confirm source, paper, and live-journal quiescence.
Record the configured SQLite, source-log, and paper-log paths, plus the derived live-journal path
(`paper_log.parent()/live_journal.log`, as in `main.rs::live_journal_path`). Capture private copies
of all four and record **each original path and each copy hash**. Recheck sizes and hashes after
the copy. Bind these exact path-and-hash entries to the seal and crash-recovery rehearsal; an
earlier online snapshot is not the stopped cutover snapshot.

For C1 on these stopped, hash-recorded copies, require zero continuation-6 rows (open or
terminal) in SQLite `decision_pending`. Query the copy read-only with `immutable=1`:
`SELECT COUNT(*) FROM decision_pending WHERE json_extract(frozen_inputs_json, '$.version') >= 6`.
Inventory the Start and seal records below and require no semantic-2 `QualificationStarted`.
As a supporting check, the running binary's `status.json` revision must be an ancestor of
`f44702f^`: no binary containing #705 without C1 may have been deployed before this cut.
Require the stopped live journal to be header-only, with no admission or preparation frames
of either schema. Any nonzero census or any live frame stops this cutover. Inventory active
`CopyLatency` causes; they remain recorded and current decisions ignore them.

The effective copy budget must be exactly 120 s before intake. A lower value refuses
owner-permitted copies; a higher value permits out-of-policy copies. While stopped, set
`PE_COPY_LATENCY_BUDGET_SECS=120` in the VPS `.env`, replacing `=2`. Resolve the exact systemd
unit, its environment file, and TOML to verify the effective value before starting intake.
Record whether websocket mode is enabled. Immediately after start, read only that key from
`/proc/<pid>/environ` and confirm `120`; stop the service if it differs. Bind this check to
the running process identity and the stopped artifact hashes.

Run a fresh generation-scoped open-continuation census on the stopped copies with the reviewed
binary's `--validate-open-continuations` and record the count of **old** paper continuations; boot
finishes them under their frozen semantics before it writes the seal (verify in the boot log). Check the paper log for unmatched `FinancialPrepared`; allow the existing recovery
to converge it under recorded economics, then stop and repeat the four-artifact capture and
census. Require no unmatched Prepared before the seal. Record open positions and reconcile the
financial authority; zero old positions is not required. Inventory Start and seals. For an
unsealed Start, reconcile its hot hash to the applied `Financial15` snapshot and status hash so
the first seal's cause is the semantic change. Investigate any unexpected mismatch or seal.

At the locked cut, record the **applied** `price_impact_cap_bps`, `min_fill_price`, and
`max_fill_price` and the canonical applied hash, then reconcile the hash to status. This release
requires the owner-approved applied values for the selected release (canonical contracts in
`_GLOSSARY.md`); defaults do not prove them.
The automated seal test covers idempotence and local reopen; it does not cover a full deployment
restart or producer release. Verify the deployed seal before paper recovery and producer release.
The first seal remains unique and durable;
paper decisions and daily marks continue. An existing seal remains unchanged and this generation
produces no new qualification report. A seal-write failure keeps producers stopped.

Deploy the reviewed binary in the locked cut. Verify installed and running bytes, the new or
preserved seal, readiness, applied hash, and identifier-bound `seen_trades`, `fills`, and
`dispatch_seeds` uniqueness using the procedure below. Report daily timely continuations, paper
fills, paper returns, and typed no-fill reasons. For each first semantic-2 fill, reconcile one
`FinancialFinal`, one unique `fills` row, and its recorded book; separate returns of earlier
positions. Fee, horizon, band, depth, and Prepared-staleness refusals have separate causes.

The first durable cutover seal is a forward-only reader boundary. A continuation-6 or
economic-wire-2 write independently requires a reader supporting both paper semantics. Before
either boundary, a reviewed binary reversal is possible only after confirming no new-format
paper work was written. On uncertain seal or record durability, keep intake stopped, preserve
all records, and recover forward with a compatible reader. Never rewrite records to manufacture
rollback.

## Procedure

For #910, apply the [Protocol V2 dark-release checks](#910-protocol-v2-dark-release) at the named
steps below.

**#730 Part 1 ordinary in-era update.** Use the existing locked binary-swap procedure below
with one service restart. Copying pauses during that restart; the measured 2026-10-01
restart took 164 s, not a guaranteed bound. This update preserves the existing era and its
seal. Its additional rollback boundary is the first of three durable writes: a paper mark
recording a `closure_receipt`; an ordinary-live admission this binary records; or an activity
read commitment binding a feed observation to the original of a restamp pair listed in the same
read. Older mark readers reject the added field. Live recovery strictly replays an admission's
price receipts, which this binary may select from a closed query or from the newest of
overlapping pages that older readers reject. An older boot's obligation rebuild counts both
stamps of the pair as candidates and refuses that binding. Before the first such write, reverse
the swap only if every existing [rollback prerequisite](#rollback) also holds; after it, preserve
state and fix forward. Live remains dark unless armed.
A paper decision recording a closed-price request alone does not cross this new boundary:
paper price receipts are replayed by `--qualify`, which already refuses this era's semantic-1
Start. Stop and drain before inspecting durable state for any reversal, because shutdown can
commit queued work. Do not remove receipts or restore stale state to permit a reversal.

The wrapper's TTR provenance line reaches Forge only through the resumable
[Forge release procedure](26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md#forge-release-deployment-and-rollback)
at a drained cycle boundary, coordinated on #694. Keep prepared requests unchanged: resumed
requests retain their recorded floor; new requests record the ranking floor. Verify the installed
checkout/binary pair and restore the recorded run intent. This Forge release needs no
`pe-service` restart.

**#730 Part 2 / Phase 2 cutover.** Deploy only after recorded Phase 1 acceptance and the
owner's consent for this restart. Re-run `scripts/probe_activity_ws.py` and record the source
re-verification in [15-SOURCES.md](15-SOURCES.md) before deployment. Use the same locked,
identity-bound swap below: prepare the source checkpoint with the staged binary while the old
service runs, then activate with one restart. An ordinary in-era update preserves the existing Start
and seal and creates neither. Only the separately authorized
[#770 reset](#770-successive-financial-era-paper-pl-reset) creates a successor Start, with no new
seal. Open continuation-6 work resumes under financial
semantic 2 before the semantic-3 seal check; continuation 7 selects semantic 3. Verify boot
replay before and after REST reconciliation before deployment, then capture the first frame
fill's AC15 evidence and the frozen AC16 cohort using
[the read-only recipe](29-ACTIVITY-LATENCY-MEASUREMENT.md#730-acceptance-measurement).

Reversal to a compatible Phase 1 binary ends at the first continuation-7 pending row or
incompatible paper-log record, including `FeedIncidentChanged`. A frontier-only metadata write
or proofless empty-read commitment creates no new reader boundary. Older targets additionally
require every existing boundary, including Part 1 closure receipts, ordinary-live admissions
and restamp-pair commitments. Stop and drain before inspecting any boundary: queued shutdown
work can cross it. After a boundary, preserve all retained evidence and financial state and fix forward. These conditions also
govern reversal after a reader failure.

Runtime no longer checks admitted frames against later REST history or produces feed incidents.
Historical incident records remain decodable; `risk_halt_release_hash` continues to release
independent risk halts through their existing owner. After any restart, feed admission waits for a
fresh REST read to publish a frontier. Verify fallback during that interval, the first fresh frontier,
and subsequent feed copying. Economics and financial semantic versions are unchanged, so this
policy change alone does not seal qualification.

**#823 scope-drop release.** Preserve the current generation, Start, seal and configuration.
Prerequisites: #754 closed, owner go-ahead and #588 notified; coordinate the publisher install with
the ranker agent on Forge and sequence with #822. Use the ordinary guarded swap below. Set `$art`
to an existing retained deployment artifact directory; on resume, read back installed state and
continue only from verified results. Database checks stay read-only except the explicit additive
SQL apply.

1. **Census and boot-batch preflight, while serving.** Record the observation start, first/latest
   Start identities, source-retention epoch, readiness, followed set and legacy fences. Use the
   installed `paper_state_db_path` (`paper_state.db` under `/home/sean/prediction-markets` in the
   examples), opened with `sqlite3 -readonly` as elsewhere in this runbook:

   ```bash
   sqlite3 -readonly -header paper_state.db \
     "SELECT wallet_hex, source_trade_id, cause, fenced_at_unix FROM wallet_fences ORDER BY wallet_hex;" \
     > "$art/scope-drop-fences.before.txt"
   ```

   Record the deduplicated batch ids from the generation's first Start and every membership record
   replay actually applies; before Start use the pinned boot batch. Check **every** id still exists
   in Supabase, including restored batches never previously read. Use the read-only `ranking_read`
   helper from [release-1 step 3](#release-1-deployment-procedure), with the recorded ids in `VALUES`:

   ```sql
   WITH required(batch_id) AS (VALUES (<start-batch-id>), (<replayed-batch-id>))
   SELECT required.batch_id AS missing_batch_id
   FROM required LEFT JOIN ranking_batches USING (batch_id)
   WHERE ranking_batches.batch_id IS NULL ORDER BY required.batch_id;
   ```

   Cutover waits if any id is missing; retain and report the exact missing ids. Recheck the complete
   list before the swap, including membership changes since this census. Do not manufacture an
   empty import or replace the recorded batch with latest.

2. **Supabase, then Forge publisher.** Apply the reviewed additive schema idempotently from the
   release checkout on the authorized operator host:

   ```bash
   psql "$SUPABASE_DB_URL" -X -v ON_ERROR_STOP=1 -f scripts/supabase_schema.sql
   ```

   Before continuing, use `ranking_read` to verify the table, anon SELECT grant/policy and installed
   RPC definition against the reviewed SQL:

   ```sql
   SELECT to_regclass('public.ranking_neg_risk_group_spans'),
          has_table_privilege('anon', 'public.ranking_neg_risk_group_spans', 'SELECT');
   SELECT policyname, roles, cmd, qual FROM pg_policies
   WHERE schemaname = 'public' AND tablename = 'ranking_neg_risk_group_spans';
   SELECT pg_get_functiondef('public.publish_ranking_batch_v2(text,jsonb,jsonb,jsonb)'::regprocedure);
   ```

   Install the publisher on Forge with the ranker agent through the
   [Forge release procedure](26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md#forge-release-deployment-and-rollback).
   Keep frozen requests unchanged: a request without `neg_risk_group_ids` changes no span. Wait for
   a **new** batch prepared by the updated publisher; record its batch id and saved request hash.
   Read back that batch and its group set with `ranking_read`:

   ```sql
   SELECT batch_id, publish_key, classifier_version FROM ranking_batches WHERE batch_id = <new-batch-id>;
   SELECT group_id FROM ranking_neg_risk_group_spans
   WHERE from_batch_id <= <new-batch-id>
     AND (to_batch_id IS NULL OR <new-batch-id> < to_batch_id) ORDER BY group_id;
   ```

   Compare the full sorted result with the saved request's `neg_risk_group_ids`.
   Span presence alone is insufficient: an unchanged group need not open a new span. Resume from
   verified SQL/publisher identities and a matching published request; do not republish a different
   set under an old key. An empty table supplies no published group evidence to the service, so
   step 3 needs only the SQL: the service imports the group set at runtime when a batch first
   carries one, and this readback is recorded whenever that batch arrives.

3. **Guarded service swap.** Stage and prepare the checkpoint while the old unit serves; record
   reviewed revision, desired/staged/installed/running hashes and helper hashes through steps 1–3
   below. Recheck the boot-batch preflight, then use steps 4–6's lock, disabled/stopped unit, fresh
   process census, atomic swap and one start. Resume by those hash and ownership checks, keeping
   the unit disabled and stopped until clearance. Read back committed `scope_drop_imported:<batch>`
   markers and `ranker_group_batch` from `meta`, and the imported drops from `wallet_scope_drops`,
   before accepting activation. Check every required batch's marker; the group batch must be the
   newest imported id. Rollback must pass the [#823 boundary check](#rollback), including on resume.

4. **Observe for 24 hours (#823 AC12).** Compare with the recorded start/retention-epoch baseline.
   Use read-only fence/drop/import queries, bounded logs and status/readiness checks: only integrity
   failures may create new fences; no late-group, covered-late or unknown-condition-redemption
   re-anchors; `wallet scope dropped` logs and import counts present; unresolved conversion and
   unknown-effect records counted; no anomaly shrinks the followed set. Confirm healthy readiness
   and copies in unaffected scopes, with legacy fences and recovery unchanged. Attribute membership
   changes to their recorded reason. Record unobserved cases explicitly; preserve all evidence and
   fix forward once the boundary exists.

**#881 tick-refinement update.** An ordinary in-era update with one restart through the locked swap
below: no configuration, schema, Supabase or Forge change, and no new financial-semantic,
continuation or economic version. Re-run `scripts/probe_activity_ws.py` before deploying, and copy
the deploy kit's read-only auditor `tick_audit.py` into `$art` once step 3 creates it. The unchanged
versions rest on its census of every recorded `/book` tick:

```bash
python3 -I "$art/tick_audit.py" census <generation-dir> <live-journal> > "$art/tick-census.<stage>.jsonl"
```

Run it while the old unit serves, again in full after the stop under the deploy lock, and again on
every resume before the swap, each into its own `<stage>` file. It must exit 0: every readable
recorded book reports a tick absent or equal to its record's tick, and the live journal is
header-only (the kit does not scan live records). Otherwise restart the old binary and do not swap.
After the final census and before the start, record the baseline once; a resume keeps it, and a
failed capture stops the deploy before the start:

```bash
if [ ! -e "$art/tick-t0.json" ]; then
  t0=$(mktemp "$art/tick-t0.XXXXXX") \
    && python3 -I "$art/tick_audit.py" capture <generation-dir> > "$t0" \
    && mv -T "$t0" "$art/tick-t0.json" || { echo 'tick capture failed: do not start'; exit 1; }
fi
chmod a-w "$art/tick-t0.json"
```

Each day for three days after the start, run
`python3 -I "$art/tick_audit.py" verify <generation-dir> <live-journal> "$art/tick-t0.json"` and keep
its output: exit 0 passes, 1 is a failing record, 2 an operational error (including any live
record) and 3 incomplete evidence. A fourth argument, the service's journal lines since the start,
lists refusals as unproven coverage; they never pass or fail the check. The rollback boundary is
the first record that depends on the [tick rule](_GLOSSARY.md#market-admission-tick):
a paper economic record admitted from disagreeing sources or planned on a changed book tick, which an
older binary's source-backed replay rejects inside a selected qualification seal, or such an
ordinary-live admission, which closes the account under older live replay. Before it, reverse the
swap only after stop and drain and every existing [rollback prerequisite](#rollback); after it,
preserve state and fix forward.

Every step is bound to the embedded full Git revision plus exact binary bytes (#544). The binary
reports `revision=<40-hex> config_identity=runtime-applied`; `--verify-staged-identity` checks that
revision and the executable's BLAKE3 digest before staging. Continue to use sha256 for the existing
desired/staged/installed/running byte comparison (#514): **desired** = hash of the local release build;
**staged** = hash of `/tmp/pe-service.new.<desired-sha12>` on the VPS (hash-qualified so concurrent
agents cannot clobber each other's staged binary, #516); **installed** = hash of the `ExecStart`
binary; **running** = hash of `/proc/<MainPID>/exe`. A deploy holds the deploy lock from preflight
through verify-or-rollback — acquire it as the FIRST VPS action and keep the descriptor open for the
whole run: `exec 9</home/sean/.pe-deploy.lock && flock -n 9 || { echo 'another deploy holds the lock'; exit 1; }`
(a read-only descriptor: the lock file is root-owned mode 0644, so `9>` fails for `sean`; `flock` needs no write access).
The lock serializes concurrent deploy agents on the VPS; backfill/reset (dev-box `psql` paths) are
excluded instead by their own runbook precondition that the service is STOPPED while they run (docs/34).

Release 2 uses one stop/start: prepare while the old service runs, census all pe-service
processes, then disable and stop the unit and clear a fresh census before swapping the binary.
The unit stays disabled and stopped across any interruption until clearance and the swap are
complete. Every resume reruns the census: before a start it must find no matching process, and
when accepting an already healthy desired unit it may contain only that unit's freshly
ownership-verified MainPID. Earlier clearance records are audit receipts only.
Hash comparisons decide what remains, but never substitute for process clearance.

1. **Build from a clean checkout at the exact reviewed SHA** and record both identities:

   ```bash
   revision=$(git -C /home/sean/git/prediction-markets rev-parse --verify 'HEAD^{commit}')
   git -C /home/sean/git/prediction-markets status --porcelain=v1 --untracked-files=normal
   cargo build --release -p pe-service
   target/release/pe-service --version
   artifact_blake3=$(b3sum target/release/pe-service | awk '{print $1}')
   target/release/pe-service --verify-staged-identity "$revision" "$artifact_blake3"
   sha256sum target/release/pe-service
   ```

   The status command must print nothing; `--version` and the verification output must name the
   same full `revision`. A dirty release checkout fails during the build rather than emitting an
   unchecked identity.

   **Before any new ranking/cycle capture**, complete the versioned cache finalization with the
   new, reviewed `pe-bootstrap` binary on Forge:

   ```bash
   pe-bootstrap cache-finalize-v2 --db <reviewed-cache> --stage-record <new-stage-record>
   ```

   Use the existing `forge_pause.sh pause/status/restore` procedure only at that cache boundary.
   Preserve another owner's pending cycle and its frozen manifest; do not replace its pointer,
   re-finalize its cache beneath it, or start a competing cycle. Retain the new stage record before
   allowing new capture/ranking through `scripts/rank_and_push.sh` and its normal append-only
   publication. Restore only this task's recorded Forge flag, enablement, and activity independently.
   The wrapper's later cutover finalization binds its certified export and installed cache bytes
   before pass two; it does not replace this pre-capture finalization.
2. **Ship** hash-qualified, with the reviewed census script and ownership helper (the VPS checkout
   does not carry `scripts/`; record `sha256sum scripts/deploy/pe_service_census.sh
   scripts/deploy/generation_common.sh` from the release checkout as `<census-sha256>` and
   `<common-sha256>`):
   `scp -i ~/.ssh/id_personal target/release/pe-service sean@82.22.32.225:/tmp/pe-service.new.<desired-sha12>`
   `scp -i ~/.ssh/id_personal scripts/deploy/pe_service_census.sh sean@82.22.32.225:/home/sean/pe-service-census.<desired-sha12>.sh`
   `scp -i ~/.ssh/id_personal scripts/deploy/generation_common.sh sean@82.22.32.225:/home/sean/pe-generation-common.<desired-sha12>.sh`
3. **Preflight and checkpoint preparation on the VPS** (lock first; the service keeps running):

   ```bash
   exec 9</home/sean/.pe-deploy.lock && flock -n 9 || { echo 'another deploy holds the lock'; exit 1; }
   cd /home/sean/prediction-markets
   systemctl is-enabled pe-service; systemctl is-active pe-service
   systemctl show pe-service -p MainPID -p InvocationID -p ExecMainStartTimestamp -p NRestarts -p ExecStart -p WorkingDirectory -p FragmentPath -p DropInPaths -p UnitFileState -p WantedBy -p Restart -p RestartUSec -p KillSignal
   pid=$(systemctl show pe-service -p MainPID --value)
   sha256sum target/release/pe-service "/proc/$pid/exe" /tmp/pe-service.new.<desired-sha12> .env smoke-test/service.toml
   printf '%s  %s\n' '<census-sha256>' /home/sean/pe-service-census.<desired-sha12>.sh \
     '<common-sha256>' /home/sean/pe-generation-common.<desired-sha12>.sh | sha256sum -c - \
     || { echo 'staged census or ownership helper differs from the release'; exit 1; }
   chmod 0755 /home/sean/pe-service-census.<desired-sha12>.sh
   chmod 0755 /tmp/pe-service.new.<desired-sha12>
   /tmp/pe-service.new.<desired-sha12> --version
   /tmp/pe-service.new.<desired-sha12> --verify-staged-identity '<reviewed-40-hex>' '<staged-blake3>'
   stat -c '%d %n' target/release /tmp     # equal device ids ⇒ the rename below is atomic
   jq '.source_health, {bankroll,open_positions,fills_total,last_event_seq,watchlist_size}' status.json
   stat -c '%s %Y' smoke-test/source_events.log
   ```

   Expected contract: `enabled`, `active`, `UnitFileState=enabled`, `WantedBy=multi-user.target`,
   `Restart=on-failure`, `RestartUSec=10s`, `KillSignal=2`, staged = desired, installed = running.
   The staged `--version` revision and verified BLAKE3 must match step 1 in addition to the sha256
   equality. These active/enabled states describe a fresh deploy. A resumed guarded deploy must
   remain disabled and stopped until step 5; do not repair enablement early. If installed and running
   already equal desired, rerun and clear the census of other processes and prove installed-unit
   ownership before accepting the healthy service in step 6. If installed is desired but running
   is prior, complete step 4's disable/stop and clearance before step 5. Other unit-policy or
   ownership drift stops the deploy for a reviewed correction.

   **Resuming a stopped deploy.** When the unit is disabled and inactive with `MainPID=0`, there is
   no `/proc/$pid/exe` to hash and, after the swap, no staged file: skip those commands. If
   `target/release/pe-service` still hashes to the prior binary and the staged file exists, go to
   step 4's cleared census and swap. If it already hashes to the desired binary, run
   `target/release/pe-service --version` and `--verify-staged-identity` against step 1, then go to
   step 4's cleared census and on to step 5. In both cases the unit stays disabled and stopped
   until that fresh clearance. For #910, also apply [dark release resume](#dark_release_resume).

   Before activation, while the old service still runs, prepare the disposable source checkpoint
   with the staged binary against the exact installed paper-state path:

   ```bash
   set -euo pipefail
   art=/home/sean/.pe-deploy-artifacts/<desired-sha12>
   install -d -m 0700 "$art"
   umask 077
   if /tmp/pe-service.new.<desired-sha12> --prepare-source-checkpoint \
     --paper-state /absolute/path/to/installed/paper_state.db \
     > "$art/checkpoint-prepare.stdout" 2> "$art/checkpoint-prepare.stderr"; then
     printf '0\n' > "$art/checkpoint-prepare.exit"
   else
     prepare_status=$?
     printf '%s\n' "$prepare_status" > "$art/checkpoint-prepare.exit"
     exit "$prepare_status"
   fi
   ```

   Run this before the guarded binary swap in step 4. It is also the
   [open-continuation census](#565-open-continuation-census-before-deployment); a nonzero exit stops
   the deploy. The command derives the canonical source path
   from installed activation metadata and reads Start without upgrading or writing the database. It
   reads checkpoint invalidation authority first and captures the open continuation rows
   before bounding the source log. Stored frontiers are not restored. It verifies that finite prefix through its last complete
   frame, excludes incomplete bytes without repair, and performs no HTTP requests. An active or
   undecodable invalidation record selects a full walk; unreadable authority refuses publication
   until quiesced recovery. A record-read I/O error stops preparation. Compatible artifacts raw-verify
   and extend incrementally. A proven wrong prefix digest invalidates the artifact only if that exact
   artifact and authority generation are still current; otherwise preparation starts again.
   Interrupted preparation can restart while the old process serves. Publication failure before
   rename preserves the previous artifact; after rename a complete new artifact may remain despite
   a directory-sync error. Retain the successful receipt line documented
   [below](#737-release-1-checkpoint-restart-and-rollback).

   Record checkpoint loading, deferred verification and boot suffix processing durations separately
   from first-copy time, plus checkpoint use and prefix/suffix sizes. Admission logs report wallet
   bracket elapsed/outcome and tick budget, starts, acceptances, deferrals and unstarted candidates.
   A deferred boot emits no `source checkpoint raw prefix verified` event at boot: the owner's
   `source checkpoint prefix verified` line carries `elapsed_ms` after listening, covering the raw
   prefix hash and verified continuation through the frozen boot tail.
   Compare these stages with the captured restart baseline; BLAKE2 throughput is not a BLAKE3 restart
   measurement. The launch deadline uses [`maintenance_interval_secs`](./_GLOSSARY.md#configuration-defaults--concrete-values);
   the admission cooldown starts at `ADMISSION_RETRY_SECS` and doubles per consecutive bracket
   failure up to `ADMISSION_RETRY_MAX_SECS`, defined by
   [`admission_retry_secs`](./_GLOSSARY.md#admission_retry_secs) and
   [`admission_retry_max_secs`](./_GLOSSARY.md#admission_retry_max_secs). Re-anchor cadence and the refresh-only
   cooldown remain [`anchor_refresh_secs`](./_GLOSSARY.md#anchor_refresh_secs); started work may overrun
   the launch deadline.

4. **Census, stop and atomic swap.** While the old unit still serves and its executable is still
   installed, run the census (the staged, hash-checked copy of `scripts/deploy/pe_service_census.sh`
   from step 2; read-only; on resume check its sha256 again first). It matches every
   process whose executable is any pe-service binary (installed, `.bak-*` or staged, by name or by
   size and sha256), or whose argv names this generation's config resolved against the process cwd,
   whether or not it holds state files open. It records PID, `/proc` start time, executable path and
   sha256 (read through `/proc/<pid>/exe`, so a deleted or replaced executable still hashes), cwd
   and argv, one JSON line per match and a summary line. Exit 0 is clear, 3 is matches found, 2 is a
   candidate that could not be inspected; anything but 0 is not clear.

   ```bash
   pid=$(systemctl show pe-service -p MainPID --value)
   census() { /home/sean/pe-service-census.<desired-sha12>.sh --config smoke-test/service.toml \
     --cwd-root /home/sean/prediction-markets --binary target/release/pe-service \
     --binary-glob 'target/release/pe-service*' --binary-glob '/tmp/pe-service.new.*' "$@"; }
   census --allow "$pid" > "$art/census.serving.jsonl"; echo "serving census exit=$?"   # MainPID listed, not counted
   tail -1 "$art/census.serving.jsonl"
   ```

   Go on to the stop only after a serving census that exits 0 (a missing or failing script stops
   the deploy here, while the old unit still serves). Report every other match. Before stopping a
   verified stray, repeat the census, check its PID/start-time/hash/config identity against the
   first record, then record its exit; rerun until it exits 0.

   Tell the owner before the pre-approved stop/start. In the same shell holding the deploy lock,
   with `$art` from step 3, record the baseline and stop the unit before touching its executable:

   ```bash
   set -euo pipefail
   pid=$(systemctl show pe-service -p MainPID --value)
   cp status.json "$art/status.before.json"
   systemctl show pe-service -p InvocationID -p MainPID -p ExecStart -p WorkingDirectory > "$art/unit.before"
   [ -f target/release/pe-service.bak-<prior-sha12> ] || cp -p target/release/pe-service target/release/pe-service.bak-<prior-sha12>
   sha256sum target/release/pe-service.bak-<prior-sha12>       # = prior (= installed = running)
   sudo systemctl disable pe-service
   sudo systemctl stop pe-service
   systemctl show pe-service -p ActiveState -p SubState -p UnitFileState -p MainPID > "$art/unit.stopped"
   [ "$(systemctl is-enabled pe-service || true)" = disabled ]
   [ "$(systemctl is-active pe-service || true)" = inactive ]
   [ "$(systemctl show pe-service -p MainPID --value)" = 0 ]
   [ ! -e "/proc/$pid" ]
   ```

   Repeat the census now, without `--allow`; it must exit 0, clear of **every** match, including an
   old boot paused after checkpoint load and any preparation:
   `census > "$art/census.cleared.jsonl"`. Save the clearance alongside both unit-state
   receipts. If any match remains or cannot be inspected, leave the unit disabled and stopped,
   tell the owner, and do not swap/start. Every interrupted deploy repeats this census on resume;
   a previous receipt grants no clearance. Only after this fresh clearance:

   ```bash
   chmod 0755 /tmp/pe-service.new.<desired-sha12>
   mv -T --no-copy /tmp/pe-service.new.<desired-sha12> target/release/pe-service && sync -f target/release/pe-service
   sha256sum target/release/pe-service                         # installed = desired, unit still stopped
   ```

5. **Config deltas for this deploy** (see each PR's "Deployment impact": `.env` / TOML boot knobs,
   PATCH/INSERT of the live `service_config` rows the new binary reads — seed `on conflict do nothing`
   never updates an existing row), then **one activation**. Confirm the installed desired hash and
   a fresh clear census before `sudo systemctl enable pe-service` followed by
   `sudo systemctl start pe-service`. On resume, repeat disable/stop and clearance before starting;
   never enable while an old process remains. If the new unit already runs healthy, rerun the census
   of other processes and the ownership proof before accepting it. The disable/stop guard prevents
   an old-unit crash from launching the new binary before clearance.
6. **Verify**:

   Verify an eligible paper copy and one exact settlement, the recovered wallet's old-market
   first-entry refusal, unsafe-wallet quarantine, later progressive admissions and Supabase
   projection convergence. Prove ownership with the staged, hash-checked helper from step 2:
   `( . /home/sean/pe-generation-common.<desired-sha12>.sh && verify_installed_unit_owner ) && echo owned`
   (a subshell, because the helper exits on failure); it proves the stable unit PID runs the
   installed binary with its exact argv, environment and cwd. For #910, the
   [post-start dark check](#dark_release_posture) runs this ownership proof from the helper already
   loaded in the locked shell. Check the invalidation fence is present before the first
   retention tick. Record the prepare output, every census, disabled/stopped states, ownership proof
   and restart timings. Full/checkpoint restart preserves retained history, ledger and financial
   state. Retention checkpoints require fix-forward recovery as documented in the release-2 section;
   format-2 checkpoints also require fix-forward recovery as documented in the #737 section
   below. Its historical format-1 rollback matrix does not authorize reversal of this release
   or override existing financial-era boundaries.
   After financial clearance, recover forward with a compatible implementation. Stop
   and drain before assessing this boundary: queued controls can commit during shutdown. Never
   restore stale state or delete fences manually.

   ```bash
   systemctl show pe-service -p MainPID -p InvocationID -p ExecMainStartTimestamp -p NRestarts -p ExecStart -p WorkingDirectory
   pid=$(systemctl show pe-service -p MainPID --value); sha256sum "/proc/$pid/exe" .env smoke-test/service.toml
   journalctl -u pe-service -n 100
   target/release/pe-service --version
   jq '{revision,applied_config_hash,tasks,runtime_config,watchlist_projection,source_health}' status.json
   curl -s localhost:8080/health/ready
   ```

   A new `InvocationID`, PID, and start timestamp prove activation; `NRestarts` must not increase
   afterwards (no restart loop); running hash = desired; embedded and `status.json.revision` equal
   the reviewed revision; `status.json.applied_config_hash` equals
   `runtime_config.applied_hash`; every critical task is running with no sticky failure; and
   `ExecStart`, `WorkingDirectory`, and the
   `.env` / `service.toml` hashes match step 3 as adjusted by the reviewed step-5 config delta;
   clean boot (no config-parse error, pre-Start watchlist selected from
   `latest_ranking` or post-Start structural membership replayed from the Start-bound paper log,
   then fenced and deferred wallets excluded from live; `service_config poll loop started`, no poll failures; since #542 an admitting
   swap or backfill is preceded by `hot-watchlist admission state prepared`).
   An empty replayed post-Start generation is valid and boots with zero live wallets; an empty
   pre-Start or Start-pinned Supabase read still refuses boot. Check that an empty generation
   follows a synchronized post-Start `MembershipChanged` record before treating it as expected.
   **With `polymarket_activity_ws_enabled=true` (#530/#546)**: two consecutive `status.json`
   publications, each paired immediately with `/health/ready`, must show all three
   `source_health.ws_readers` records, `ws_live_reader_count >= 2`, `ws_sink_poisoned=false`,
   `copy_admission_blocked=false`, and at least two readers' `normalized_activity_rows_total`
   advancing between the publications; readiness must carry none of `activity_ws_unavailable`,
   `activity_ws_redundancy_degraded`, `activity_ws_sink_poisoned`, `copy_admission_blocked`; the
   source log's size/mtime must advance (append-only file; no content inspection here). Repeat
   reader copies cannot create duplicate rows by construction — `seen_trades`, `fills` (keyed by the
   `wf|leader|source_trade_id|…` idempotency key), and `dispatch_seeds` (keyed by the dispatch id
   derived from it) are all primary-keyed on the trade's own identity, and acceptance scenario R6
   proves three copies produce one row each — so the post-deploy check is identifier-bound: for any
   watched `source_trade_id` observed after activation, expect `seen=1`, except that a
   continuation-7 frame fill keeps `seen=0` until an equal-identifier REST group commits (frame
   no-fill and no-copy terminals mark it seen); an aliased counterpart is seen under its own
   identifier. In every case the bounds remain `fills<=1`, `seeds<=1`, `no_copy<=1` and
   `fills+no_copy<=1`; a frame decision owns its single terminal even when its equal-ID echo arrives before that terminal. Otherwise record
   `not observed`.

   ```bash
   id=<source_trade_id>
   sqlite3 -readonly -header paper_state.db "select (select count(*) from seen_trades where source_trade_id='$id') as seen, (select count(*) from fills where idempotency_key like 'wf|%|$id|%') as fills, (select count(*) from dispatch_seeds where source_trade_id='$id') as seeds, (select count(*) from no_copy_dispositions where source_trade_id='$id') as no_copy;"
   ``` If the second publication cannot
   establish two live readers, stop and drain, then reverse the swap only if the #730 Part 2, Part 1
   and all existing [rollback prerequisites](#rollback) permit it; otherwise preserve state and
   fix forward instead of waiting. Record the readers'
   `consecutive_reconnects` and drop cadence: a churn pattern is the evidence for any keepalive
   follow-up (the first-party client sends `ping` every 5 s; `pe-service` does not).

### #910 Protocol V2 dark release

After merge, deploy only `pe-service` with the [guarded procedure](#procedure), including step 6.
This release is a binary swap with zero schema or configuration migrations. Fresh
dispatch staging needs an armed account with a verified sealed credential binding.

#### `dark_release_posture`

Under the deploy lock, run the same dark check at step 3 serving preflight, after step 4's drain
and fresh cleared census before swap, immediately before step 5's single start, and after that
start before accepting step 6. In each fresh locked shell, set `common_helper` to
the step 2 staged helper, `common_sha256` to its recorded hash, and `session_pooler_url_file`
to the protected mode-0600 session-pooler URL file. Load the database-admin URL with
`read -r … && export` and keep it out of argv and shell tracing, as in the
[rehearsal setup](#bounded-final-head-rehearsal).

```bash
dark_release_setup() {
  SERVICE_MUTATE=(sudo -n systemctl)
  if printf '%s  %s\n' "$common_sha256" "$common_helper" | sha256sum -c - &&
    . "$common_helper" &&
    read -r SUPABASE_DB_URL < "$session_pooler_url_file" && export SUPABASE_DB_URL; then
    return 0
  fi
  if [[ "$1" == desired ]]; then
    dark_release_stop || echo 'dark release stopped proof failed' >&2
  fi
  return 1
}
```

Define step 4's `census` and the functions in this section before running setup so the
stopped proof is available even if the helper cannot load. Run `dark_release_setup` exactly once
in each fresh locked shell. Its argument is the binary installed when that shell starts,
`prior` or `desired`. Keep the helper loaded in that shell through the swap and start.
Stop the procedure on refusal. Set `live_journal` to `live_journal.log` beside the configured event log and
`paper_state` to the configured paper-state database. Save the serving roster's census receipt
in the step 3 release directory. Each checkpoint requires the exact roster, both modes `off`
for every account, zero credential rows, the header-only journal, and zero unfinished dispatch seeds.
Use `serving`, `drained`, `pre-start`, and `post-start` as the checkpoint names.

```bash
dark_release_posture() {
  local receipt="$art/dark.$1" credentials seeds
  PGOPTIONS='-c default_transaction_read_only=on' account_census_receipt > "$receipt.accounts" || return 1
  if [[ "$1" != serving ]]; then
    cmp -s "$art/dark.serving.accounts" "$receipt.accounts" || return 1
  fi
  credentials=$(PGOPTIONS='-c default_transaction_read_only=on' psql_service_db -XqAt -v ON_ERROR_STOP=1 \
    -c 'select count(*) from public.account_credentials;') || return 1
  printf '%s\n' "$credentials" > "$receipt.credentials" || return 1
  [[ "$credentials" == 0 ]] || return 1
  cmp <(printf 'EDGE\001') "$live_journal" > "$receipt.journal" 2>&1 || return 1
  seeds=$(sqlite3 -readonly "$paper_state" \
    "select count(*) from dispatch_seeds where state = 'pending_paper';
     select count(*) from dispatch_seeds where state = 'ready' and finalized_at_unix is null;") || return 1
  printf '%s\n' "$seeds" > "$receipt.seeds" || return 1
  [[ "$seeds" == $'0\n0' ]]
}
```

Retain each checkpoint's result, including any read error. For step 6, set `desired_sha256`
and `revision` from step 1, `status_path` to the serving status file, `ready_url` to its
loopback readiness URL, and `live_accounts_stale_after_secs` from the
[live accounts freshness bound](_GLOSSARY.md#dispatch-custody-and-reconciliation).
Run `dark_release_post_start post-start` for step 6's ownership proof. It uses the helper already
loaded in the locked shell. Retain the listening and checkpoint receipts from the
same invocation beside the step 3 `checkpoint-prepare.stdout` in `$art`. Require
`checkpoint_used=true`. The boot's offset, sequence, hash, and prefix digest equal the prepared
receipt unless the prior invocation republished the checkpoint after preparation
([`CHECKPOINT_PUBLISH_SECS`](_GLOSSARY.md#configuration-defaults--concrete-values)).
Require the same running PID and invocation across checkpoint, listening, readiness, and live control.

```bash
dark_release_startup_receipts() {
  local journal=$1 invocation=$2
  journalctl -u pe-service "_SYSTEMD_INVOCATION_ID=$invocation" -o json --all > "$journal" || return 1
  jq -se --arg invocation "$invocation" '
    [.[] | select(._SYSTEMD_INVOCATION_ID == $invocation) | .MESSAGE | fromjson?] as $events |
    any($events[]; .message == "pe-service listening") and
    any($events[]; .message == "source checkpoint verification completed" and .checkpoint_used == true)
  ' "$journal" >/dev/null
}
```

```bash
dark_release_post_start() {
  local receipt="$art/dark.$1" pid invocation started now
  dark_release_posture "$1" || return 1
  read_service_process_snapshot || return 1
  pid=$SERVICE_SNAPSHOT_PID invocation=$SERVICE_SNAPSHOT_INVOCATION
  started=$(systemctl show pe-service -p ExecMainStartTimestamp --value) &&
    started=$(date -u -d "$started" +%s) || return 1
  printf '%s  %s\n' "$desired_sha256" "$SERVICE_BINARY" | sha256sum -c - > "$receipt.identity" || return 1
  (verify_installed_unit_owner) >> "$receipt.identity" 2>&1 || return 1
  printf '%s\n' "MainPID=$pid" "InvocationID=$invocation" "StartedUnix=$started" >> "$receipt.identity" || return 1
  dark_release_startup_receipts "$receipt.journalctl" "$invocation" || return 1
  curl -fsS --output "$receipt.ready" "$ready_url" &&
    jq -e '.ready == true and ((.issues // []) == [])' "$receipt.ready" >/dev/null || return 1
  cp "$status_path" "$receipt.control" && now=$(date -u +%s) || return 1
  jq -e --arg revision "$revision" --argjson start "$started" --argjson now "$now" \
    --argjson max "$live_accounts_stale_after_secs" '
    .revision == $revision and (.live | .control_available == true and .stale == false and
    (.fetched_at_unix | type == "number" and . >= $start and . <= $now and $now - . < $max))
  ' "$receipt.control" >/dev/null || return 1
  read_service_process_snapshot && [[ "$SERVICE_SNAPSHOT_ACTIVE" == active &&
    "$SERVICE_SNAPSHOT_PID" == "$pid" && "$SERVICE_SNAPSHOT_INVOCATION" == "$invocation" ]]
}
```

Run the checks in an `if` in the locked shell so a read failure reaches the failure action.
A failed or unreadable check blocks the next deploy action. At serving preflight leave the prior
invocation serving. Once the desired binary is installed, keep the lock and run the disable and
stop even if the unit has no PID. Attempt stop even if disable fails. Use step 4's stopped proof
and fresh census before recovery.

```bash
dark_release_stop() {
  "${SERVICE_MUTATE[@]}" disable pe-service || :
  "${SERVICE_MUTATE[@]}" stop pe-service || :
  local unit="$art/unit.dark-refusal"
  systemctl show pe-service -p ActiveState -p SubState -p UnitFileState -p MainPID > "$unit" || return 1
  grep -Fxq UnitFileState=disabled "$unit" &&
    grep -Fxq ActiveState=inactive "$unit" &&
    grep -Fxq MainPID=0 "$unit" || return 1
  census > "$art/census.dark-refusal.jsonl"
}
```

Preserve the evidence and fix forward after any live append. Otherwise follow the runbook's
recovery only after the stopped proof.

#### `dark_release_resume`

Follow the [ordinary resume rules](#procedure). Reacquire the lock in the fresh shell, define
the census and dark checks, and run the setup for the installed binary as described above.
Run `dark_release_resume` as described below before proceeding with the deploy and again after
any start. Use distinct resume checkpoint names and keep the serving receipt for the roster comparison.

- If the shell ended before `dark.serving.accounts` was completed, rerun serving preflight
  under the lock with `dark_release_posture serving`. Use the completed receipt for roster
  comparison from then on.
- While the verified prior invocation still serves and the unit is enabled, run
  `dark_release_resume resume-prior prior "$pid"` before proceeding to step 4's ordinary stop.
  The census allows the verified prior PID and the direct dark check compares its roster with
  the serving receipt.
- If the shell ended between step 4's disable and stop, read the PID with
  `pid=$(systemctl show pe-service -p MainPID --value)`. Compare the sha256 of `/proc/$pid/exe`
  with the recorded prior sha256. Run `dark_release_resume resume-prior-disabled prior "$pid"` with the
  verified PID, then finish step 4's stop. Leave the unit disabled.
- While stopped, run `dark_release_resume resume-stopped stopped` for a clear census and direct dark check.
- When verifying the desired invocation, run `dark_release_resume resume-desired desired "$pid"`
  with its verified PID for the census and post-start acceptance.

Use the same [failure action](#dark_release_posture) for a refusal.

```bash
dark_release_resume() {
  local checkpoint=$1 invocation=$2
  case "$invocation" in
    prior|desired) census --allow "$3" ;;
    stopped) census ;;
    *) return 1 ;;
  esac > "$art/census.dark.$checkpoint.jsonl" || return 1
  if [[ "$invocation" == desired ]]; then
    dark_release_post_start "$checkpoint"
  else
    dark_release_posture "$checkpoint"
  fi
}
```

The stored modes and absence of sealed credentials keep the release dark through an interruption
or reboot. Before reversal, run the [rollback matrix](#737-release-1-checkpoint-restart-and-rollback)
from the reviewed release checkout on the build box using the exact prior binary. Retain its
exit and output receipts in the release directory. In the locked VPS shell set `prior_binary`
to the preserved backup and `prior_sha256` to the prior hash recorded at the swap.
Require `dark_release_reverse` and all
existing [rollback prerequisites](#rollback) before the reversed swap. A live append,
incompatible durable state, or failed rollback gate requires preservation and fix-forward recovery.

```bash
dark_release_reverse() {
  dark_release_resume reverse stopped || return 1
  local output="$art/rollback-matrix.log"
  printf '%s  %s\n' "$prior_sha256" "$prior_binary" | sha256sum -c - || return 1
  [[ $(<"$art/rollback-matrix.exit") == 0 ]] &&
    grep -Fq "rollback executable identity: $prior_sha256 " "$output" &&
    ! grep -Fq 'SKIP previous_binary_' "$output"
}
```

## #544 database, paper-boundary, and site activation lane

Before staging the service, apply the additive projection function/schema and then the guarded
configuration migration while version one still serves:

```bash
psql "$SUPABASE_DB_URL" -v ON_ERROR_STOP=1 -f scripts/supabase_schema.sql
psql "$SUPABASE_DB_URL" -v ON_ERROR_STOP=1 -f scripts/migrate_service_config_544.sql
```

The migration allows only the exact hot and retired key sets, deletes only the reviewed retired
rows, and aborts before mutation while listing any unknown key. Reload/verify the PostgREST schema
cache, prove `service_watchlist_replace_v1(timestamptz,jsonb)` is executable only by
`service_role`, and prove the remaining `service_config` rows are the complete 17-key allowlist
with only `kelly_fraction_override` permitted absent. In particular, the mandatory
`price_impact_cap_bps` row must be present at the canonical seed and `per_trade_cap` must remain
`unlimited`.

The first v2 service activation resolves the configured source and paper event-log paths plus the
derived `live_journal.log`, then captures immutable version-one bindings for each: canonical path,
physical tail, last sequence, and last hash.
It then resumes the machine-owned paper migration phase across restarts, reloads the complete
Supabase bankroll/positions authority, runs the activity/position bracket, records final tails,
and installs only the synchronized v2 main before producers start. Configure
`PE_SUPABASE_AUTHORITATIVE=true` and point `PE_LEGACY_WALLET_HISTORY_PATH` at the captured legacy
input. Do not add a history sidecar service or any periodic position-reseed step.

Only before the first v2 append or active-state commit, preserve the failed side and restore the
immutable v1 main with:

```bash
PE_PAPER_V1_BACKUP_PATH="$PAPER_V1_BACKUP" \
PE_PAPER_FAILED_SIDE_PATH="$FAILED_PAPER_SIDE" \
pe-service --rollback-paper-v1
```

After either boundary, rollback refuses; restart the same v2-compatible binary to resume the
recorded roll-forward. A path/hash/phase/binary mismatch is a stop condition, not a reason to
reseed or delete migration state.

Activate the dashboard as its own `pe-site` lane. Build it from the reviewed commit with `npm ci`,
`npm test`, and `npm run build`; record the commit and staged artifact hash, and stage the
hash-qualified release path early if useful. Do not switch the unit's release path until the new
service has completed one successful `service_watchlist_replace_v1` transaction and the returned
token, count, and rows have been independently verified. Then activate that reviewed release,
restart only `pe-site`, and verify `systemctl is-active pe-site` plus the Overview page's Watched
tab and count. The site pages membership, wallet statistics and settled markets by unique keys;
it must show a valid empty or nonempty watched set only when runtime-token → the whole watchlist
traversal → runtime-token and count agree; induce no database writes during this read check.
Site rollback restores the prior release path and restarts only `pe-site`; the additive RPC/schema remain
installed. If service rollback to the legacy publisher is still permitted, roll the site back
first—the token-guarded reader must never run against the legacy producer.

## #530 websocket rollback ordering

Disabling `polymarket_activity_ws_enabled` reverts observation to poll-only — proven
byte-identical by scenario WS3. With websocket mode enabled, REST observations older
than the copy budget (now 120 s) still fail closed; websocket-off bypasses the age
checks. **Reverse dependency order is mandatory**: while a Δ=2 ranking batch is latest,
first restore and publish a Δ=20 ranking, verify the newest
`ranking_batches.latency_shift_secs = 20` and that pe-service applied that batch, and
only then disable the flag. After #705's first durable cutover seal, continuation-6
write, or economic-wire-2 write, a pre-#530 binary is not a rollback target. Stop
intake, preserve records, and recover forward with a compatible binary.

## Historical #510 pre-Start restart semantics

This section applies only to the legacy era before `QualificationStarted`. Its successor-gated
Supabase catch-up cursor makes a healthy legacy restart's boot catch-up a zero-RPC no-op; a non-zero
replay count is the bounded, idempotent gap heal for an earlier legacy authority failure. The
one-time `--backfill-supabase` cutover tool is also legacy-only and is refused after Start.

In the financial era this cursor is neither steady-state authority nor a financial progress marker.
The Start-bound `paper_bankroll.last_prepared_seq`, together with synchronized
`FinancialPrepared`/`FinancialFinal` receipts, owns financial sequencing and restart recovery.

## #508 Phase A config cutover (A0–A4)

Every production update is a predicated compare-and-swap. Save each returned `value` and
`updated_at`; zero rows from A3, A4, or a reversal means another writer won, so stop and reconcile.
A1 may return zero because the row already exists; A1b is authoritative in either case.

```sql
-- A0: capture both predicate tokens before any mutation.
select key, value, updated_at
from service_config
where key in ('price_impact_cap_bps', 'per_trade_cap')
order by key;

-- A1: only if per_trade_cap is absent, install the old-binary-safe posture.
insert into service_config (key, value, value_type, description, updated_by)
select 'per_trade_cap', 'mode_default', 'text',
       'Per-trade cap cutover posture (#508)', '<operator>'
where not exists (select 1 from service_config where key = 'per_trade_cap')
returning key, value, updated_at;

-- A1b: re-select and retain the exact tokens the later UPDATE will predicate on.
select key, value, updated_at
from service_config
where key in ('price_impact_cap_bps', 'per_trade_cap')
order by key;

-- A3: after A2, use the A1b price-impact tokens; exactly one row must return.
update service_config
set value = '100', updated_by = '<operator>', updated_at = now()
where key = 'price_impact_cap_bps'
  and value = '<A1b-price-impact-value>'
  and updated_at = '<A1b-price-impact-updated-at>'
returning key, value, updated_at;

-- A4: last, use the A1b per-trade tokens; exactly one row must return.
update service_config
set value = 'unlimited', updated_by = '<operator>', updated_at = now()
where key = 'per_trade_cap'
  and value = '<A1b-per-trade-value>'
  and updated_at = '<A1b-per-trade-updated-at>'
returning key, value, updated_at;
```

A2 is the normal binary deploy/restart above. Verify clean boot and that the last-known-good shared
impact gate is applied before A3; apply A4 only after A3 is observed. Retain the old binary and
captured tokens through two valid orders. Rollback changes `per_trade_cap` first, then either restore
the gate row and restart the current binary, or restore the old binary and only then restore the old
gate-row value. Each reversal uses the current `value, updated_at` tokens and must return exactly one
row.

## #508 Phase D ordinary-live installation and owner mode request

### D1 — install the service

Install the service-scoped age identity at a root-owned path with mode `0600`. Install the committed
`pe-service` drop-in that maps it as `LoadCredential=pe-age-identity:<identity-path>`, then run
`systemctl daemon-reload` and verify the effective unit with `systemctl cat pe-service`. Deploy the
Phase-D binary in that same swap/restart operation. Verify the running service advertises
`live_control_contract: "owner_requested_mode_v1"` on `/health/ready` before attributing the new
mode behavior to it. The marker also appears on an unhealthy 503 response.
An account already requesting `live_tiny` can become effective when this service starts; deployment
does not wait for an additional arming action. Inventory existing requested and effective modes
before the swap.

### D2 — owner mode request

Keep both modes `off` through the [#910 dark release](#910-protocol-v2-dark-release). The owner
uses **Request mode** for `live_tiny` only after [D3 pre-arm](#d3_v2_prearm) passes. Request `off`
to disarm. Observe the audited effective-mode transition and the `status.json` mode state,
control availability and age, and credential-binding readiness.

### D3 — Ordinary live go-live

1. Complete the [dark release](#910-protocol-v2-dark-release). Deploy and verify
   [#808](https://github.com/sppburke/prediction-markets/issues/808) redemption recovery and
   preparation clearance on the running revision while both modes are `off`. Record that revision
   and mode evidence before arming.
2. Owner, before sealing:
   - Use a polymarket.com account with a Deposit Wallet deployed on or after 2026-05-04, holding
     $1,000 pUSD and no positions: the first live Baseline fails on a nonempty venue inventory or
     a zero balance.
   - From that deposit wallet, approve pUSD for both CTF exchanges
     (`0xE111180000d2663C0091e4f400237545B87B996B` and
     `0xe2222d279d744050d28e00520010520000310F59`) and the Neg Risk Adapter
     (`0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296`; the CLOB rejects negative-risk buys without
     it), and Conditional Tokens `isApprovedForAll` for both collateral adapters
     (`0xAdA100Db00Ca00073811820692005400218FcE1f` and
     `0xadA2005600Dec949baf300f4C6120000bDB6eAab`). Active polymarket.com deposit wallets held
     these CTF approvals on 2026-10-27 ([15-SOURCES](15-SOURCES.md#last-research-pass)).
     For Protocol V2, approve pUSD for ExchangeV3 and grant Router operator approval on
     PositionManager. The owner authorizes funding, approvals, and arming separately.
     [Polymarket contract addresses](https://docs.polymarket.com/resources/contracts)
   - Refresh the CLOB's cached balance and allowances (`GET /balance-allowance/update` with
     `asset_type=COLLATERAL` and `signature_type=3`, L2-authenticated): the CLOB checks orders
     against that cache, and pe-service reads it before every order. The CLOB's
     `GET /balance-allowance` answer must then report the on-chain balance, and allowances of at
     least that balance for both CTF exchanges, the Neg Risk Adapter, and ExchangeV3.
   - Create the Relayer key for the signer address of `private_key` and check it: a nonce read
     (`GET /v1/account/transactions/params?address=<signer>&type=WALLET` with the key's
     `RELAYER_API_KEY` and `RELAYER_API_KEY_ADDRESS` headers) must name the signer's address, as
     pe-service requires. A 200 answer alone proves nothing: the endpoint also answers 200 for a
     missing or wrong key, naming another address.
   - Seal one bundle in `/admin/accounts` with `private_key`, `deposit_wallet`, `api_key`,
     `api_secret`, `api_passphrase`, and `relayer_api_key`. Leave **Sizing mode** unset.
     Plaintext must never enter `.env`, Supabase, logs, or shell history.
3. Operator: pass the read-only [pre-arm checks](#d3_v2_prearm).
4. Owner: request `live_tiny`. Operator: confirm the audited effective-mode transition.
5. After arming, never re-seal the bundle or change the service identity or site recipient, and
   never trade, deposit or withdraw manually in that wallet. The live-Baseline preservation rule
   in [Rollback](#rollback) also applies while mode is `off`.

Credential, venue, financial, resolver, source, risk, and redemption checks apply per order and
do not change the owner's requested mode.

#### `d3_v2_prearm`

Verify D3 step 1 on the running revision before the read-only checks. Verify the service's loaded
age identity matches the site's `PE_AGE_RECIPIENT`, the venue inventory is empty, and sealed bundle
metadata matches the account binding. Confirm account sizing is unset, shared sizing is
`cash_fraction`, and inspect the `status.json` live block.

Read the wallet's pUSD `balanceOf` and each spender's `allowance` on chain. Record the results in
`onchain_readback` using the L2 shape `{"balance":"…","allowances":{"<spender address>":"…"}}`
with quantities in decimal atomics. Save the refreshed L2 `GET /balance-allowance` response in
`l2_readback`. On both reads, each of the two CTF exchanges, Neg Risk Adapter and ExchangeV3
must cover the full on-chain pUSD balance. The refreshed L2 balance must equal that balance.

Verify the Conditional Tokens operator approvals for both collateral adapters from D3 step 2.
Use the PositionManager `isApprovedForAll` results as `router_operator` and
`autoredeemer_operator`. From service egress, save the configured Polygon RPC responses for
`eth_chainId`, `eth_getTransactionReceipt`, the `finalized` block, and the canonical block at
the receipt's number to `chain_readback`, `receipt_readback`, `finalized_readback`, and
`canonical_readback`. Set `receipt_tx_hash` to the hash requested in the receipt read.
Run `d3_v2_prearm` with these receipts and require exit 0 before the `live_tiny` request.

```bash
d3_v2_prearm() {
  [[ -n "$running_revision" && "$running_revision" == "$verified_808_revision" &&
     "$requested_mode" == off && "$effective_mode" == off &&
     "$router_operator" == true && "$autoredeemer_operator" == false ]] || return 1
  python3 -I - "$onchain_readback" "$l2_readback" "$chain_readback" "$receipt_readback" \
    "$finalized_readback" "$canonical_readback" "$receipt_tx_hash" <<'PY'
import json
import re
import sys

*paths, requested_hash = sys.argv[1:]
onchain, l2, chain, receipt, finalized, canonical = [
    json.load(open(path), parse_float=str) for path in paths
]
spenders = (
    "0xe111180000d2663c0091e4f400237545b87b996b",
    "0xe2222d279d744050d28e00520010520000310f59",
    "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",
    "0xe3333700ca9d93003f00f0f71f8515005f6c00aa",
)
balance = int(onchain["balance"])
for read in (onchain, l2):
    allowances = {address.lower(): int(amount) for address, amount in read["allowances"].items()}
    if int(read["balance"]) != balance or any(allowances[spender] < balance for spender in spenders):
        sys.exit("pUSD balance or allowance readback failed")
receipt, finalized, canonical = (response["result"] for response in (receipt, finalized, canonical))
height = int(receipt["blockNumber"], 16)
finalized_height = int(finalized["number"], 16)
hashes = (receipt.get("blockHash"), finalized.get("hash"), canonical.get("hash"))
block_hash, finalized_hash, canonical_hash = hashes
sys.exit(not (
    int(chain["result"], 16) == 137 and int(receipt["status"], 16) == 1
    and receipt.get("transactionHash") == requested_hash
    and all(isinstance(value, str) and re.fullmatch(r"0x[0-9a-f]{64}", value) for value in hashes)
    and height <= finalized_height and height == int(canonical["number"], 16)
    and block_hash == canonical_hash
    and (height < finalized_height or block_hash == finalized_hash)
))
PY
}
```

Ordinary Router collection starts after Relayer confirmation and uses the remainder of the
shared monotonic attempt timer, with a signed wall-clock deadline. Strict replay checks
the retained ordering and signed deadline. The shared action machine keeps unresolved Router
attempts closed after restart.

## Rollback

The [Data API v2 installation](#data-api-v2-phase-1-installation) requires fix-forward recovery;
a pre-v2 target cannot read the retired venue routes regardless of the historical checks below.

**#823 scope drops and #822 activity anomalies:** installed-mode rollback requires an absent
`meta` `scope_drop_boundary_unix` and every prerequisite below. The previous binary ignores the
additive table, membership values, group keys and import markers. Existing writers record the key
atomically with the first `scope_dropped` disposition or revision retained without a fence, or
durably before a live `PrePostScopeDropped` append. Two additional writers, the poller's
`RecordingFetcher` and migration boot's `DurableRecordingFetcher`, complete
`PaperStateDb::record_scope_drop_boundary` before their first
[anomaly-schema page append](_GLOSSARY.md#non-executable-activity-row-anomalies-822); a failed marker
write prevents the append and read. Healthy reads create no new boundary and never reopen an
existing one. Afterwards preserve state and fix forward.

Migration writes the marker into `migration_boot.active_main`, which remains the side database
until installation. Before installation the existing
[#544 migration phase/log gate](#544-database-paper-boundary-and-site-activation-lane) requires
forward recovery; absence in the fixed main does not permit rollback. After installation the
installed-state SQL check below sees the preserved marker.

Before reversing the ordinary [Procedure](#procedure)'s swap, hold the deploy lock, disable/stop
and drain, clear the process census, then run this unchanged check against the exact installed
paper-state path (shown in the working directory as `paper_state.db`):

```bash
set -euo pipefail
sqlite3 -readonly paper_state.db "SELECT value FROM meta WHERE key='scope_drop_boundary_unix'"
if [ "$(sqlite3 -readonly paper_state.db "SELECT EXISTS(SELECT 1 FROM meta WHERE key='scope_drop_boundary_unix')")" != 0 ]; then
  echo 'rollback refused: scope-drop boundary exists or could not be read; fix forward'
  exit 1
fi
```

Only a successful absent-row check permits the reversed swap and one start, with all existing
identity, census and compatibility checks. Repeat it on every resumed rollback before replacing
the executable; a serving-time or earlier receipt grants no clearance.

**#808 ordinary live:** rollback additionally requires a stopped-and-drained service, a verified
header-only live journal, and every existing rollback prerequisite below. Older binaries cannot
decode `CollateralCredited`; after any live append this rollout fixes forward. While any account
has a live Baseline, never re-seal its bundle or change the loaded service identity or site
recipient, including while mode is `off`.

**#757 copy pipeline:** fix forward after the new binary's first recorded decision. Every new
decision, including a Shadow decline, records `KillOnly` economics that a pre-#757 binary cannot
verify at boot. Before that first decision the prior binary may return; afterwards restore the
sizing, band, watchlist and mode rows hot or ship a fix. Gate C's next-UTC-midnight horizon is
compiled. The previous rules are in docs/32 "Rules before #757".

**#752 group YES gate:** no forward-only boundary; pre-#752 builds such as `7e43d59` read `meta` by exact key, decode the new reason and ignore the group mappings.

**#782 15-minute gate F** (with [#869](https://github.com/sppburke/prediction-markets/issues/869)'s test-series slug condition): no forward-only boundary; earlier builds ignore the Gamma series fields and decode the new reasons (`series_recurrence:…`, `series_slug:…`). Gate F changes neither the financial semantic nor the canonical hash, so release it, or roll it back, only while the current generation is sealed.

**Release-2 retention prerequisite:** fix forward. Once the fence is installed, 6e09b86 cannot
use/publish a checkpoint; after the first punch it refuses the source log. Never reverse to that
binary or restore stale state. Preserve all retained evidence, durable receipt commitments, compact
feed archives, entry history, fences and financial state. Intentional paper-retention disposal is
owned only by the retention job; live evidence is never erased.

**#730 Part 2 compatibility prerequisite:** stop and drain before inspection. A compatible
Phase 1 target is available only before the first continuation-7 pending row or incompatible
paper-log record, including a feed incident. Frontier-only metadata and proofless empty-read
commitments do not cross this boundary. An older target must also satisfy the Part 1
closure-receipt, ordinary-live-admission and restamp-pair boundaries and every prerequisite
below. Reader failures do not waive these conditions; after a boundary preserve state and fix
forward without deleting records or restoring stale state.

**#747 copied-listing boundary:** a build containing #747 aggregates a transaction whose fills the
venue lists again 1–8 s later as its earliest listing. From the first read commitment holding such a
copy, an older target cannot verify or replay that commitment (both re-aggregate recorded pages):
preserve state and fix forward. Forge installs #747 only after this service runs a build containing it
([docs/26](26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md)).

**#595 paper-service compatibility boundary:** preserve state and fix forward for this rollout
until boot compatibility with the previous executable is proved. A filtered membership record
retains the existing paper format, but this rollout has no old-binary boot rehearsal. The first
empty post-Start membership record is a hard forward-only boundary: the previous executable
refuses that empty generation at boot. Keep the prior binary backup for forensics; do not reverse
the swap on a restart loop after this boundary.

For earlier releases without a forward-only compatibility boundary, the same swap, reversed,
plus one restart is triggered by any missing reader record, fewer than two live readers on the
second bounded check, sink poison, a restart loop, an unexplained financial-state change, or a
hash mismatch. After L13 control journal records are written, recover service faults forward
with an L13-compatible binary while preserving modes and all durable dispatch and journal work.

**Compatibility prerequisite (#565):** reverse to a pre-#565 executable only while no synchronized
schema-3 reconciliation page has become durable in the source log (the first successor poll page
crosses that boundary, before any commitment or version-4 continuation exists). After it, preserve
all retained evidence and financial state and roll forward with an executable that retains schema-3 page and version-4 continuation
compatibility plus any later durable contracts below; see the
[open-continuation census](#565-open-continuation-census-before-deployment). Never delete records or
rewrite rows to make an older reader accept them.

**Financial-era compatibility prerequisite (#584):** every ordinary rollback after Start must retain
the pre-#545 version-2 continuation decoder. Those records survive the financial-era reset and remain
boot inputs of the generation. The durable `target_revision` in
`/home/sean/pe-financial-era.json` is the first compatible revision. The rollback target must be that
revision or a reviewed descendant that retains the decoder and every later durable contract below.
A post-#565 artifact without the decoder fails boot with `verify terminal pending …: missing field era`.

**#588 compatibility prerequisite:** before the first durable payload-2 read commitment, the
first durable continuation-5 write and the first `history_only_bracket` disposition write, the
financial/schema reader prerequisites above still apply. After the earliest of those writes, use a
reader retaining the new versions and disposition and roll forward; an older reader lacking any of
the three contracts is no longer a rollback target.
Preserve retained source records and effects, receipt commitments, feed archives, fences,
financial records, and publication artifacts. Continuation 5 and terminal-evidence version 5 are distinct contracts; use the
[glossary compatibility table](_GLOSSARY.md#continuation-and-commitment-compatibility-588).

For this live-control cutover, deploy SQL, then site, then service. An old service can still be
running after SQL or site deployment; the site identifies its legacy readiness contract. A new
service identifies the owner-requested contract through the readiness marker. Once L13 records
exist, do not restore a pre-L13 service binary. Preserve requested and effective modes and recover
with a compatible binary that reads the new journal records.

Before the cutover, use read-only queries and local journal inspection to record deployed account
requested/effective modes, callable RPC signatures and grants, account events, open dispatch
targets, retained paper decisions, and live-journal recovery work. Recheck after each phase:

| Observed phase | Check |
|---|---|
| SQL only | The locked mode RPC accepts only a proposal matching the current owner request. The old site's non-null `enabled` settings save and retired review actions fail visibly without changing mode or events. **Request mode** remains available. |
| SQL and site | The new site labels stored `enabled` as history, leaves **Request mode** visible, and identifies an unmarked legacy readiness response as the old service. Check an unavailable readiness response separately. |
| SQL, site, and service | The marked readiness body identifies the owner-requested contract on 200 and 503. Compare requested and effective modes, control availability, and retained dispatch/journal work against the inventory; an existing `live_tiny` request may reconcile immediately. |


## #737 release 1 checkpoint restart and rollback

Install the checkpoint-invalidation drop-in with root and verify it before the binary swap:

```bash
sudo install -d -m 0755 /etc/systemd/system/pe-service.service.d
sudo install -o root -g root -m 0644 deploy/systemd/pe-service.service.d-checkpoint-invalidation.conf \
  /etc/systemd/system/pe-service.service.d/checkpoint-invalidation.conf
sudo systemctl daemon-reload
systemctl show pe-service -p RestartPreventExitStatus
```

The effective `RestartPreventExitStatus` must include 78.
A service exit with 78 means durable checkpoint quarantine failed. Stop and drain the service;
finish or terminate every preparation before running recovery while quiesced:

```bash
pe-service --recover-source-checkpoint --paper-state <installed-path>
```

Once the old-binary fence exists, recovery first installs and syncs a fenced, active
next-generation invalidation record. Only then does it remove checkpoint state and truncate the
receipts sidecar to the durable records below the retention boundary, syncing each change and the
directory. It preserves the fence, retention authority, receipts prefix and feed archives at every
intermediate step. A record rename followed by failed directory sync is visible but not yet durable;
recovery completes that sync before proceeding. Without retention, receipts may be removed and
rebuilt from zero. The persistent lock remains. Never delete the receipts file by hand. Preserve
the database, paper/live logs and retained source evidence. With no checkpoint present, failure to
write/sync the invalidation record still selects quarantine status 78. See release-2 recovery below
before attempting any manual start or host reboot.

Retain the successful `--prepare-source-checkpoint` stdout before deployment: offset, sequence,
hash, `prefix_blake3`, `capture_unix_ms`, `published_unix_ms`, validated continuation count and
receipts-file path. The actual printed form is:

```text
source checkpoint published offset={} sequence={} hash={} prefix_blake3={} capture_unix_ms={} published_unix_ms={} validated={validated} receipts={}
```

The restart's `source checkpoint verification completed` event must report `checkpoint_used=true`
and match that binding and digest to establish the initial AC-A age. Deferred boot serves before
the `source checkpoint prefix verified` event, then publishes. A prefix mismatch invalidates and
stops; later boots full-walk and refuse corrupt frames. Clearance happens automatically when a
verified publication of the current generation is durably installed, by the next boot's full walk
or `--prepare-source-checkpoint`. There is no separate clearance command. Unreadable authority forces
full walks and cannot publish
until the quiesced recovery above; after recovery the next boot full-walks and publishes, and the
following boot can use its checkpoint.

The runtime owner extends only the newly captured suffix at the compiled intervals in
[`_GLOSSARY.md`](_GLOSSARY.md#durable-log-migration-and-supervisor-boundaries-544). Each attempt logs
`source checkpoint publication attempt`; successful installation logs `source checkpoint published`
and appends only new 80-byte receipt records to `<source-log>.boot-checkpoint.receipts` under
its persistent lock. After fsyncing those records it atomically replaces the smaller manifest
(format 2 at epoch zero, format 3 after retention) at `<source-log>.boot-checkpoint`; it contains
`receipt_count` and reducer projections, with no receipt list. Preserve the manifest, receipts,
invalidation fence, retention authority and committed feed files together in coherent captures.
A crash before manifest installation leaves its previous named receipt prefix valid; uncommitted
sidecar bytes are ignored. Boot converts a format-1 manifest once, sidecar first; a failed conversion
keeps format 1 usable. Bad record checksums, torn named records or a tail mismatch invalidate
checkpoint use under the existing lock, preserving the durable receipts prefix and fence. Rebuild
verifies pins and the retained suffix; missing/invalid prefix metadata beside a punched log requires
a coherent capture restored. Only without retention may publication recreate receipts from zero.
Deploy snapshot and archive inventories include `.retention` and nested `.feed/` files alongside
the manifest, `.receipts` and `.invalidation` companions.
Once retention exists, the running service holds in memory only the receipts from the boundary to
the tail (about 64 bytes each) plus a constant-size commitment to the retired ones, and reads retired
records from `.receipts` through a handle opened at boot or at the first advance (#745). Memory for
receipt metadata therefore tracks the roughly 7-day window rather than the whole history; disk still
grows by 80 bytes per frame. The sidecar is a live dependency: a lost or damaged record below the
boundary makes reads that need it fail closed as a missing receipt and blocks the next advance's
audit, so restore it only from a coherent capture.
The exact format is canonical in
[`_GLOSSARY.md`](_GLOSSARY.md#durable-log-migration-and-supervisor-boundaries-544).
This release uses fix-forward recovery: `d998fbf` cannot read the format-2 checkpoint. I/O failures
log ERROR
`source checkpoint publication retry`, retain identical
bytes and capture time, and retry without another reducer walk. The next hourly candidate replaces
that pending candidate. Protocol refusals log `source checkpoint candidate refused`. A generation
change or an incremental integrity failure triggers restart. Installed anchors that pass the
[boot reuse conditions](_GLOSSARY.md#causal-re-anchor-and-rehearsal-rules-557) stay live at listening
regardless of age; runtime refresh rechecks stale anchors in the background. The listening event
reports `live_wallets` and the sorted `live_wallet_list` from the locked effective projection.
Maintenance's first tick runs at startup, so wallets requiring admission can start runtime brackets
right after listening; each tick sleeps only after it completes. Admission retry timing and fair launch order are defined in
[`admission_retry_secs`](_GLOSSARY.md#admission_retry_secs) and
[`maintenance_interval_secs`](_GLOSSARY.md#configuration-defaults--concrete-values).
Audit the invocation's flattened JSON journal lines for `source checkpoint published`,
`source checkpoint publication retry`, and `source checkpoint candidate refused`. Successful
receipt lag is `published_unix_ms - capture_unix_ms`; last-published age and pending-candidate age
are separate. Missing receipt/binding evidence or a failed publication leaves AC-A incomplete.

Before a rollback, run the matrix against the previous production binary, which already has the source checkpoint
and its retention fence (today `cfaf643`); the same command runs `previous_binary_reuses_runtime_tail_anchor`:

Set `prior_binary` to the absolute path to the previous production binary and `art` to the
release artifact directory on the build box. Run `prior_binary_rollback_matrix` and retain both
receipts, including on a failure.

```bash
prior_binary_rollback_matrix() {
  local result=0
  PE_ROLLBACK_SERVICE_BINARY="$prior_binary" cargo nextest run -p pe-service --all-features \
    --test scenario_source_log_boot previous_binary --no-capture > "$art/rollback-matrix.log" 2>&1 || result=$?
  printf '%s\n' "$result" > "$art/rollback-matrix.exit" && [[ "$result" == 0 ]]
}
```

Without the variable (CI leaves it unset) the matrix prints SKIP and returns early, and
`previous_binary_reuses_runtime_tail_anchor` prints SKIP and checks only this build; neither proves rollback
compatibility. Record the printed executable identities and every row's result in the deployment artifacts. Each row runs in both directions, the
previous binary and then this build, from the row's own record, with the wallet marked `reanchor_required` so boot
walks it before listening:

| Invalidation record | Outcome for both binaries |
|---|---|
| Absent | Checkpoint-assisted, prefix verified after listening; record left at generation 0, fenced |
| Inactive | Checkpoint-assisted, prefix verified after listening; record keeps its generation, fenced |
| Active | Full verified walk; the next checkpoint clears it; fenced |
| Unreadable | Status 78 before listening, record kept; `--recover-source-checkpoint` installs generation 1; that boot full-walks and publishes; the next boot is checkpoint-assisted |

Every row requires, from the previous binary, refusal of a corrupt frame after the checkpoint and an idempotent exact
covered retry; from both, boot admission before listening, graceful drain, unchanged balances, history and decisions,
no fence on the wallet, complete history and effective live membership. An unexpected observation fails its row and
removes authorization to roll back that state. Stop and drain before reversal, preserve retained evidence and all
financial state, never undo clearance or restore stale state. The unit drop-in that stops restarts on status 78 serves
both binaries.

Historical: the format-1 rollback gate ran this test against `e224e32`, a binary older than the checkpoint, with these
declared outcomes; its command does not apply to the current tree:

| Invalidation record | Previous `e224e32` outcome | Following new-reader outcome |
|---|---|---|
| Absent | Allowed: raw-prefix verifies before serving; ignores lock/record | Checkpoint-assisted |
| Inactive | Allowed: raw-prefix verifies before serving; preserves record | Checkpoint-assisted |
| Active with checkpoint present | Allowed: raw-prefix verifies before serving; preserves record | Full verified walk, publication, active clearance |
| Unreadable | Allowed: raw-prefix verifies before serving; preserves record | Repeated full verified walks; quiesced recovery, full walk/publication, then checkpoint-assisted |


For AC-A, set `invocation`, `restart_utc`, and `window_end_utc` from the retained invocation and
explicit UTC window; write the scoped journal before extracting it. Every journal extract here uses
`--all`: without it, `journalctl -o json` prints messages over 4,096 bytes as `null`, which stops
`fromjson`:

```bash
journalctl -u pe-service "_SYSTEMD_INVOCATION_ID=$invocation" --since "$restart_utc" --until "$window_end_utc" -o json --all > checkpoint-journal.jsonl
jq -ce '
  . as $journal | (.MESSAGE | fromjson) as $line |
  select($line.message == "source checkpoint published" or
         $line.message == "source checkpoint publication retry" or
         $line.message == "source checkpoint candidate refused") |
  (if $line.message == "source checkpoint published" then
     ["offset","sequence","hash","prefix_blake3","capture_unix_ms","published_unix_ms","write_ms","bytes","attempt"]
   elif $line.message == "source checkpoint publication retry" then
     ["error","capture_unix_ms"]
   else ["reason","capture_unix_ms"] end) as $required |
  if all($required[]; . as $key | $line | has($key)) then
    {journal_unix_us:$journal.__REALTIME_TIMESTAMP, event:$line}
  else error("checkpoint event missing required receipt fields") end
' checkpoint-journal.jsonl > checkpoint-events.jsonl
```

An owner that has not yet completed a publication has no `last_published_capture_unix_ms`; use the
matched staged receipt for that initial interval. Keep its capture time separate from the pending
candidate's timestamp. Do not treat a missing publication or an extraction failure as a pass.

### Release-1 deployment procedure

Use this order for #737 in one deployment shell. Set `$art` to the retained deployment artifact
directory before starting. Keep database queries and evidence collection read-only throughout;
retain artifacts outside the service's state paths. Run heavy database/log captures only after the
observation window closes. The preparation, drop-in installation and guarded activation are the
deployment actions described above; this procedure makes no trading or policy change.

1. **Pin the recipe and prove rollback.** Record the merged release revision and the checksum of
   [`docs/29`](29-ACTIVITY-LATENCY-MEASUREMENT.md#730-acceptance-measurement), including its AC-B
   checks and AC-C census. Run the previous-binary matrix above on the exact release head before
   deployment and retain stdout and stderr, executable identities and every row result. A skip is no proof.

   ```bash
   set -euo pipefail
   umask 077
   install -d -m 0700 "$art"
   git rev-parse HEAD > "$art/release-revision.txt"
   sha256sum docs/29-ACTIVITY-LATENCY-MEASUREMENT.md > "$art/docs29.sha256"
   ```

   Use the merged revision's recipe for the later shared capture and audit; verify its checksum
   again before running it.

2. **Install restart prevention.** Run the root drop-in installation above and retain
   `systemctl show pe-service -p RestartPreventExitStatus`; it must include 78.

3. **Freeze the baseline.** Set `$status_path` to the installed status file and `$SUPABASE_DB_URL`
   to the authorized database connection. The helper enforces read-only transactions and ignores
   local psql startup files. Retain the baseline maximum batch, its survivors, status and journal cursor before
   preparation and restart:

   ```bash
   ranking_read() {
     PGOPTIONS='-c default_transaction_read_only=on' \
       psql "$SUPABASE_DB_URL" -X -v ON_ERROR_STOP=1 "$@"
   }
   baseline_batch=$(ranking_read -Atc 'SELECT max(batch_id) FROM ranking_batches')
   [[ "$baseline_batch" =~ ^[0-9]+$ ]]
   printf '%s\n' "$baseline_batch" > "$art/baseline-batch.txt"
   ranking_read --csv -c "SELECT batch_id, rank, wallet_hex, last_trade_unix FROM ranking_entries WHERE batch_id = $baseline_batch AND survives IS TRUE ORDER BY rank" \
     > "$art/baseline-survivors.csv"
   cp -- "$status_path" "$art/status.baseline.json"
   journalctl -u pe-service -n 1 --show-cursor -o json --all > "$art/journal.before.jsonl"
   systemctl show pe-service -p InvocationID -p ExecMainStartTimestamp > "$art/invocation.before"
   ```

4. **Prepare and census.** Run the staged `--prepare-source-checkpoint` command in the main
   [Procedure](#procedure), step 3, while the old service serves, retaining stdout, stderr and exit
   status. Its open rows are captured before the log bound; stored frontier collections are ignored.
   Preparation retains unpruned reducer candidates. Runtime publication prunes them through the
   shared paper-state handle only after a complete `wal_checkpoint(PASSIVE)` barrier (busy zero,
   every WAL frame checkpointed). An incomplete or failed barrier leaves the previous manifest
   installed and retries at the next hourly publication. Record the logged manifest bytes and
   retained activity trigger/candidate/commitment, daily-boundary and routed-frame counts.
   A nonzero exit stops
   deployment. Keep the printed publication
   receipt for AC-A's initial age and binding match.

5. **Swap with guards.** Use the deployment lock, identity checks and guarded atomic swap in
   the main [Procedure](#procedure), steps 1–4. Preserve the previous binary for forensics and all retained evidence and financial state.

6. **Restart once with the owner's explicit consent.** Use the main [Procedure](#procedure), step 5,
   only after that consent.
   Recheck installed/running identities first so an already activated release gets no extra restart.
   Capture the new invocation:

   ```bash
   systemctl show pe-service -p InvocationID -p ExecMainStartTimestamp > "$art/invocation.after"
   invocation=$(sed -n 's/^InvocationID=//p' "$art/invocation.after")
   restart_timestamp=$(sed -n 's/^ExecMainStartTimestamp=//p' "$art/invocation.after")
   restart_utc=$(date -u -d "$restart_timestamp" +'%Y-%m-%dT%H:%M:%S.%NZ')
   ```

7. **Verify AC-A.** Use that invocation's start timestamp and `pe-service listening` line to prove
   start-to-listening at most 60 s. The owner must log `source checkpoint prefix verified` within
   four minutes and publish. Match the staged receipt's offset, sequence, hash and `prefix_blake3`
   to `checkpoint_offset`, `checkpoint_sequence`, `checkpoint_hash` and `prefix_blake3` in the
   boot's `source checkpoint verification completed` event with `checkpoint_used=true`.
   Record the release acceptance window ending 7,200 s after listening. AC-A and AC-B begin at
   restart; AC-C selects receipts from listening. All windows end at `window_end`. Retain bounded
   startup evidence and derive the bounds from the listening line's journal epoch, preserving its
   full precision for docs/29's nanosecond inputs:

   ```bash
   startup_until_utc=$(date -u +'%Y-%m-%dT%H:%M:%S.%NZ')
   journalctl -u pe-service "_SYSTEMD_INVOCATION_ID=$invocation" --since "$restart_utc" --until "$startup_until_utc" -o json --all > "$art/startup-journal.jsonl"
   listening_unix_us=$(jq -ser '
     [.[] | . as $journal | (.MESSAGE | fromjson) as $line |
      select($line.message == "pe-service listening") | ($journal.__REALTIME_TIMESTAMP | tonumber)] |
     if length == 1 then .[0] else error("expected one listening event for this invocation") end
   ' "$art/startup-journal.jsonl")
   window_end_unix_us=$((listening_unix_us + 7200000000))
   window_end_unix_ms=$((window_end_unix_us / 1000))
   listening_ns=$((listening_unix_us * 1000))
   window_end_ns=$((window_end_unix_us * 1000))
   window_end_utc=$(date -u -d "@$((window_end_unix_us / 1000000)).$(printf '%06d' "$((window_end_unix_us % 1000000))")" +'%Y-%m-%dT%H:%M:%S.%NZ')
   jq -n --arg invocation "$invocation" --arg restart "$restart_utc" --arg end "$window_end_utc" \
     --argjson listening_ns "$listening_ns" --argjson window_end_ns "$window_end_ns" \
     '{invocation:$invocation, restart_utc:$restart, window_end_utc:$end,
       listening_ns:$listening_ns, window_end_ns:$window_end_ns}' > "$art/window.json"
   ```

   After the window closes, run this section's `checkpoint-journal.jsonl` extraction above for the
   full AC-A window. Each hourly publication must succeed on its first attempt.
   At every instant, age of the latest successfully published binding capture must stay within
   `CHECKPOINT_PUBLISH_SECS` plus the largest logged publication lag in the window; use the
   [compiled interval](./_GLOSSARY.md#durable-log-migration-and-supervisor-boundaries-544).
   Lag is `published_unix_ms - capture_unix_ms`. Report pending candidate capture times separately.
   Missing observations, an unmatched initial receipt or any failed publication leave AC-A incomplete.

8. **Capture closing status and batch visibility.** From `window_end` minus 120 s, copy status every
   10 s. Each iteration also records a read-only maximum-batch query with its start and completion
   times. Continue through the first copy sampled after `window_end`. Set `release_revision` to the
   deployed embedded revision. Run with step 7's bounds in the same shell as the `ranking_read` helper:

   ```bash
   install -d -m 0700 "$art/status-copies"
   next_copy_unix_ms=$((window_end_unix_ms - 120000))
   : > "$art/max-batch-reads.jsonl"
   while :; do
     now_unix_ms=$(date -u +%s%3N)
     if (( now_unix_ms < next_copy_unix_ms )); then
       delay_ms=$((next_copy_unix_ms - now_unix_ms))
       sleep "$(printf '%d.%03d' "$((delay_ms / 1000))" "$((delay_ms % 1000))")"
     fi
     copy_started_unix_ms=$(date -u +%s%3N)
     sample="$art/status-copies/$copy_started_unix_ms.status.json"
     cp -- "$status_path" "$sample"
     read_started_unix_ms=$(date -u +%s%3N)
     read_exit=0
     max_batch=$(ranking_read -Atc 'SELECT max(batch_id) FROM ranking_batches' \
       2> "$sample.max-batch.stderr") || read_exit=$?
     read_completed_unix_ms=$(date -u +%s%3N)
     jq -cn --arg sample "$sample" --arg batch "$max_batch" \
       --argjson started "$read_started_unix_ms" --argjson completed "$read_completed_unix_ms" \
       --argjson exit_status "$read_exit" \
       '{sample:$sample, started_unix_ms:$started, completed_unix_ms:$completed,
         batch_id:(if ($batch | test("^[0-9]+$")) then ($batch | tonumber) else null end),
         exit_status:$exit_status}' >> "$art/max-batch-reads.jsonl"
     (( read_exit == 0 ))
     [[ "$max_batch" =~ ^[0-9]+$ ]]
     jq -e --arg revision "$release_revision" '
       .revision == $revision and (.live_wallets | type == "array") and
       all(.live_wallets[]; type == "string" and test("^0x[0-9a-f]{40}$")) and
       ((.live_wallets | unique | length) == (.live_wallets | length)) and
       (.live_wallets_at_unix_ms | type == "number" and floor == .)
     ' "$sample" > /dev/null
     if jq -e --argjson end "$window_end_unix_ms" \
       '.live_wallets_at_unix_ms > $end' "$sample" > /dev/null; then
       break
     fi
     next_copy_unix_ms=$((next_copy_unix_ms + 10000))
   done
   ```

   Choose the last copy from the deployed revision whose `live_wallets_at_unix_ms` is at or before
   `window_end`; that field's value is S.
   Retain that copy, the following copy and all timed reads. Missing or malformed live fields mean
   incomplete evidence, never an empty set. The closing latest batch is the shared result of the
   last read completed at or before S and the first read started at or after S. Differing results
   need retained commit-order evidence or AC-B stays incomplete; `created_at` alone cannot resolve
   them. Build `ac-b-closing-batch.json` from these reads and S, and run docs/29's closing-batch check.

9. **Take one shared capture after the window.** Run the pinned docs/29 committed-WAL/source/paper
   capture once with `<membership-from-paper-seq>`, retaining its stdout and prefix bounds. Choose
   that paper sequence to include every record used in `[restart, S]` and any earlier record needed
   to substantiate a closing exclusion. The printed database snapshot start must be at or after
   `window_end`; it is AC-C's separately recorded routing cutoff. A missing reference requires an
   earlier capture start, never an omitted reference. Use the same capture for both audits and
   docs/29's inspection/export; its membership sources and deferrals are already in the `KEEP` set.

10. **Audit AC-B and AC-C on retained evidence.** Extract the admission journal through `window_end`,
    decoding each entry's `MESSAGE` as a flattened service JSON event and retaining its timestamp:

    ```bash
    journalctl -u pe-service "_SYSTEMD_INVOCATION_ID=$invocation" --since "$restart_utc" --until "$window_end_utc" -o json --all > "$art/admission-journal.jsonl"
    jq -ce '
      . as $journal | (.MESSAGE | fromjson) as $line |
      select($line.message == "maintenance admission budget completed" or
             $line.message == "admission launch order" or
             $line.message == "wallet bracket completed" or
             $line.message == "full_rerank: ready wallets published" or
             $line.message == "knockout: ready wallets published" or
             $line.message == "membership admission deferred") |
      (if $line.message == "maintenance admission budget completed" then
         ["elapsed_ms","deadline_expired","started","accepted","deferred","unstarted","capacity_generation"]
       elif $line.message == "admission launch order" then
         ["path","eligible","started","started_previous_keys"] +
         (if $line.path == "addition" or $line.path == "reentry" then ["first"] else [] end)
       elif $line.message == "wallet bracket completed" then ["wallet","elapsed_ms","outcome"]
       elif ($line.message | endswith(": ready wallets published")) then ["batch_id","added","paper_seq"]
       else ["wallet","stage","kind","deferral.class","context"] end) as $required |
      if all($required[]; . as $key | $line | has($key)) then
        {journal_unix_us:$journal.__REALTIME_TIMESTAMP, event:$line}
      else error("admission event missing required fields") end
    ' "$art/admission-journal.jsonl" > "$art/admission-events.jsonl"
    ```

    `attempted_batch_id` is absent when no batch was attempted; retain it and `applied_batch_id`
    wherever present. The journal's class field is `deferral.class`; the artifact uses `class`.
    Decode `eligible`, `started_previous_keys` and publication `added` as JSON-encoded strings for
    launch-order analysis. From docs/29's proven closing-batch result, set `closing_batch` to its
    integer ID. Capture survivors for the baseline, every attempted and applied batch, the closing
    batch and every published batch in between:

    ```bash
    baseline_batch=$(cat "$art/baseline-batch.txt")
    [[ "$baseline_batch" =~ ^[0-9]+$ && "$closing_batch" =~ ^[0-9]+$ ]]
    ranking_read -Atc "SELECT batch_id FROM ranking_batches WHERE batch_id > $baseline_batch AND batch_id <= $closing_batch ORDER BY batch_id" \
      > "$art/intermediate-batches.txt"
    {
      printf '%s\n' "$baseline_batch" "$closing_batch"
      jq -r 'select(.event.message == "maintenance admission budget completed") |
        .event | .attempted_batch_id, .applied_batch_id | select(type == "number")' \
        "$art/admission-events.jsonl"
      cat "$art/intermediate-batches.txt"
    } | sort -n -u > "$art/audit-batch-ids.txt"
    while IFS= read -r batch_id; do
      [[ "$batch_id" =~ ^[0-9]+$ ]]
      ranking_read --csv -c "SELECT batch_id, rank, wallet_hex, last_trade_unix FROM ranking_entries WHERE batch_id = $batch_id AND survives IS TRUE ORDER BY rank" \
        > "$art/survivors.$batch_id.csv"
    done < "$art/audit-batch-ids.txt"
    ```

    Classify each published batch not attempted in the tick summaries as superseded or unobserved.
    Account for the closing batch's survivors even if applying it failed. Use only evidence at or
    before S for transitions, attempts, deferrals, exclusions and fairness; later lines establish
    coverage only. A survivor is live only if present in the closing copy's `live_wallets`.
    Structural membership and Supabase projection do not establish that. Policy exclusions require
    evidence from the wallet's own inactivity history, knockout or capacity. Survivors refused for
    conversion-created holdings are reported with their `positions.missing_activity_mapping` evidence;
    ranks 3 and 27 must be live or excluded by an existing owner policy.

    For #840 AC3, copy the release artifact directory (`cp -a`), set `art` to the copy and re-derive
    `invocation` and `restart_utc` from its `invocation.after` as in step 6. Rerun step 7's bound
    block with `86400000000` in place of `7200000000`, then steps 8–10 (start step 8 before its
    sampling begins), so every input ends 24 hours after listening. Count venue deferrals from that
    journal extract:
    `jq -s '[.[] | .MESSAGE | fromjson | select(.message == "membership admission deferred" or .message == "anchor refresh deferred" or .message == "fixed-end activity reconciliation will retry") | {stage:(if .message == "anchor refresh deferred" then "refresh" elif .message == "membership admission deferred" then .stage else "reconciliation" end),wallet,kind:(.kind // (if (.error | startswith("asset identity resolution:")) then "identity" else "activity_or_membership" end)),error}] | group_by([.stage,.wallet,.kind]) | map({stage:.[0].stage,wallet:.[0].wallet,kind:.[0].kind,count:length,errors:map(.error // empty)|unique})' "$art/admission-journal.jsonl"`.
    Admission warnings omit the message; read it from the matching `pe-service.watchlist-deferral`
    records in that capture's `ac16-population.json`. Classify every message or error by venue versus
    local origin before reporting venue counts. Report zero restarts and zero `critical owner exited`
    over the 24 hours. Recovery requires closing-cutoff authority: refresh needs an anchor installed
    after that wallet's latest refusal, admission needs closing effective `live_wallets` membership,
    reconciliation needs disposition of the affected receipt-bound obligations. List still-deferred,
    terminally excluded and unavailable outcomes. Earlier anchors/membership, accepted-bracket logs
    and silence cannot prove recovery; zero refusals establishes availability only.

    For each continuously eligible wallet, count first admission waves (`first=true`) that started
    at least one bracket. The eligible population is that wave's additions plus eligible non-failed
    structural re-entries, using its selected pinned batch; queue keys determine their common order.
    N is the distinct eligible-wallet count across those combined calls; k is their smallest positive
    started count. Failed re-entries wait behind additions in the closing call; report their retry
    eligibility and launches separately. If there is no addition wave, that closing call offers the
    whole eligible re-entry population and is the round's first wave. The wallet must start within
    ⌈N ÷ k⌉ such ticks. Report zero-start calls
    separately. A remaining absence justified by fairness requires failures all
    `validation.intervening_activity`; missing launches, too few measured ticks or missing evidence
    leave fairness unproven. Unaccounted survivors or an unobserved final transition leave AC-B
    incomplete and require a consolidated scope revision with the diagnostics.

    Use [docs/29's AC-B reference and closing-batch checks](29-ACTIVITY-LATENCY-MEASUREMENT.md#730-acceptance-measurement)
    on the shared export, including the full `pe-service.watchlist-deferral` arrays; the journal omits
    their detailed messages. Missing or mismatched ranking, admission, knockout or capacity receipt
    references leave the corresponding judgment incomplete. Then run
    [docs/29's AC-C receipt census](29-ACTIVITY-LATENCY-MEASUREMENT.md#730-acceptance-measurement),
    including its ignored-line journal extraction from listening through the recorded capture cutoff.
    Retain every census row and its raw-versus-export receipt count. Apply its failure and insufficient
    evidence rules without substituting AC16's source-time population for the receipt census.


## #843 streamed-admission AC3 capture

At installation declare the observation start and end in UTC, the installed release revision,
status schema/revision and capture cadence. Retain the invocation-filtered journal above, including
both `ready wallets published` events, and every status update during the wave. In the first
admission wave with a newcomer, join each accepted `wallet bracket completed` to its publication
by wallet within the wave. Each must log its publication within 10 s of its accepted bracket and
appear in `live_wallets` in the next captured status whose `live_wallets_at_unix_ms` follows that
publication. Account for every typed install, history or proof rejection. Retain
paper sequences, batch identities and the status captures; report waits beside historical batches
118 and 120. A single-newcomer wave establishes latency only; AC1's held-peer scenarios establish
peer independence. Missing capture evidence leaves acceptance pending.

If no newcomer wave occurs in the declared window, record “not observed; production acceptance
pending”, name a follow-up capture, and retain the window evidence. Do not manufacture an admission
or restart.

## Release 2: retention rehearsal, deployment and recovery

Canonical retention values and invariants are in
[`_GLOSSARY.md`](_GLOSSARY.md#paper-source-retention-release-2). This release changes neither
financial tables nor sizing and adds no configuration setting. AC8's binary scenario bounds runtime
shutdown after the async entry point returns; it does not replace the existing application drain
policy. Rollout and failures use fix-forward recovery.

### O1 — isolated rehearsal

Record two commands, fresh and resume, bound to one reviewed binary and isolated directory
`/mnt/data/pm-snap/runs/<sha>-retention/`. Both use identical path overrides, loopback bind, memory
limit and local authority. Fresh capture sparsely copies `/mnt/data/pm-snap/g557` and rebinds paths
with the existing migration-path tool. Load `/mnt/data/pm-snap/authority` into local Postgres 16 and
PostgREST behind nginx on `127.0.0.1:56432/56321`, with freshly minted local keys and no production
key in the child environment. Confirm 338 `paper_fills`, matching the snapshot, before launch; stop
on mismatch. A plain SQLite copy is allowed only for this stopped, checkpointed snapshot; mutable
inputs use SQLite's online `.backup`.

Before launching, record the binary hash, authority endpoint/key-file path, every override, bind
and exact commands. Confirm the memory cap (8.3 GB), the four-CPU pin and the CPU weight (10000: a relative
scheduling preference over unrelated jobs on a shared host, not CPU isolation; the readiness samplers run at the
same weight, and each process's cgroup path and effective weight are recorded) on the service process itself,
rather than only its launcher. Resume relaunches the same progressed directory and financial state without
copying, reseeding or validating its original-copy hashes. `rehearsal545.sh` reusable-capture hash
validation is for an unchanged capture; O1's progressed resume uses its separately recorded command.

Capture epoch, boundary, pins, allocated bytes before/after, net freed space including feed copies,
lock times and pauses for every database hold (drain-list reads, blanking, candidate pages, eligibility
checks, removals and drains; largest eligible wallet included), the two wallet indexes' build time at the
first open, copy latency and memory. Record the rehearsal's readiness and issues every 1 s, and
production's every 5 s, throughout the advance (its preparation included), blanking, removals and
drains. The rehearsal's serving windows run from the advance's preparation start through
`source retention committed` in the fresh subrun (killed there) and through the `source retention`
summary in the swap-out subrun; the resumed crash-rebuild boot's window runs from its first ready
sample through the finished epoch and the 60-minute soak, and its earlier startup samples are kept
and recorded but not gated. Every rehearsal readiness sample inside a serving window must be true (a
probe timeout fails), with no stale-copy refusal, and any failure is fixed and re-measured before
deployment. An upstream outage in that window leaves O1 incomplete, and it is repeated before O2;
production's samples tell an outage from a rehearsal failure but never excuse a failed rehearsal
sample. Apply the glossary's retention rehearsal and observation gates (space, timing and the
per-kind hold bounds).

The kill command waits for `source retention committed`, verifies the authority's new epoch and
SIGKILLs only the recorded service PID before punching. **After the process dies**, record both
authority and checkpoint epochs. The intended crash window passes only when the authority holds
the new epoch and the checkpoint is still the previous epoch's. Otherwise record the actual window,
keep the progressed run for resume, and repeat the intended case in a fresh isolated subrun. Resume
finishes the committed epoch and verifies the feed inventory. No checkpoint matches the authority's
epoch in that window, so the resumed boot rebuilds from the boundary: record its listening and
readiness times. The glossary's listening/readiness gates apply to the next boot after the epoch
is finished.
Use the recorded evidence decoder (`source_mix.py`) to compare every below-boundary snapshot feed
frame byte-for-byte with the epoch-1 file and compare both counts with the authority entry. Then soak
for 60 minutes. Then, once the authority and checkpoint epochs match and the punches and log fsync are
complete, stop the recorded service and invoke the same recorded resume command without copying or
reseeding; record listening and readiness times and require at most 60 s and 300 s before O2.

Measure normal swap-out in another fresh subrun with its own sparse state, checkpoint kept, and a
fresh local authority holding the matching fills, after stopping the earlier subrun. Record paths,
PID, lock times and copy latency through its first advance and retirements.

Run each actual-6e09b86 case separately and record its pause or release point and pass condition,
against the durable inventory (`paper_state.db` and its WAL, `paper.log`, `live_journal.log`, the
source log, checkpoint, receipts, invalidation record, authority and committed feed files; 6e09b86's
own diagnostic logs are outside it). Before the fresh boot, on the restored, unfenced base, record
the inventory hashes and start a 6e09b86 preparation. From the launch, one poller (5 ms, within
600 s) observes a FLOCK on `<log>.boot-checkpoint.lock` in `/proc/locks` held by the process
executing 6e09b86 for its initial checkpoint load (about 0.5 s after it starts, for about 0.2 s),
which identifies its PID; then, within 1,800 s, that hold's release and its walk underway (no lock
of its PID; `rchar` in `/proc/<pid>/io` at least 1 GB past the release). Hold the checkpoint lock
so it blocks entering publication, and within
3,600 s confirm a waiting FLOCK of its PID with `rchar` at least the log's size (the command prints
only its final receipt). While holding the lock, SIGSTOP it and confirm within 10 s that it is
stopped and has not acquired the lock; release the lock and confirm within 10 s that it holds and
awaits none. If a phase is not established in time, kill that recorded PID, release the lock, keep
the failed-window receipt, restore a fresh unfenced base and repeat once; a second failure stops O1.
After the fresh and
resume boots have installed the fence, advanced and punched, and the service is stopped, record the
inventory, SIGCONT the preparation and require it to exit refusing publication (`UnreadableRecord`)
with the inventory unchanged. A 6e09b86 boot against the fenced, punched run refuses at its walk,
never listens and leaves the inventory unchanged; its `--prepare-source-checkpoint` started after
the fence refuses and leaves the inventory unchanged. For the census test,
on a copy restored from the base and after a recorded clear census, launch 6e09b86, SIGSTOP it at
`source checkpoint loaded`, and confirm in `/proc` that it holds no write descriptor or lock on the
source log (otherwise record the window actually reached and repeat on a fresh copy); prove O2's
census reports it and clearance refuses to start the new binary, kill that recorded PID, and confirm
a final census is clear. An old-unit crash during the deploy is covered by O2's ordering (disabled
and stopped before the swap, a fresh cleared census before any start) and by the deploy unit-state
harness attached to the issue evidence (the deploy script's own normalization functions against a
stubbed `systemctl`). Before O2, rerun that harness against the approved deploy script, record the
script's SHA-256 and the successful raw result, and stop O2 if either is missing or the run fails.
Stop on a serving-path
`Erased`/`Retired` or failed boot; retain scripts and receipts with the issue evidence.

### O2 — deployment

Follow the guarded [Procedure](#procedure): staged preparation while the old unit serves must keep
epoch zero/format 2, install no fence and erase nothing. The first census runs while the old unit
serves with its executable still installed (the staged census script, step 4). Repeat
and verify each stray's identity before stopping it. Then disable and stop the unit, confirm both states and its process exit, and clear another
readable census before swapping the binary. The unit stays disabled and stopped through clearance
and the swap, until activation begins. Each attempt records `recovery-required` in the deploy's
artifact directory before `enable`; only its verified activation, or a failure before `start` was
issued with the unit then proven disabled and stopped, removes it. A signal between `enable` and
`start`, a failed `enable` or a failed `start` disables the unit again. A SIGKILL or power loss
after `enable` can leave the desired unit enabled, and a reboot then starts it with no earlier
process alive: the latch stops an unverified deployment retry, not a systemd activation. A resume
first normalizes an unfinished activation: it tries to record a status 78, or a status that cannot
be read, before any disable or stop, and when that record cannot be written it still disables and
stops the unit and then fails the run. It does not start a previously booted binary (fence present, or an
invalidation record the service cannot read), a status-78 binary, or an attempt whose outcome was
never recorded until its required recovery is recorded: establish the attempt's outcome from the
unit's journal and record the recovery below before removing the latch. A desired unit already
running may instead be accepted after its current ownership verification, which removes the latch.
The staged deploy script handles first activation only: after a previously booted desired binary
stops, record the required recovery (preserving the fence and the retention inventory), then resume
through a fresh cleared census and the guarded activation and verification of
[Procedure](#procedure) steps 5–6, recording the attempt's latch before `enable`; never rerun the
epoch-0 preparation or remove the fence to satisfy it.
Every resume reruns the census: before a start it must find no matching process, and when
accepting an already healthy desired unit it may contain only that unit's freshly
ownership-verified MainPID; old receipts only document history. A blocked/unreadable census stops deployment and is
reported to the owner. After the swap/hash check, enable and start, run `verify_installed_unit_owner`
and prove the fence exists before the first retention job. Record all preparation/census/unit-state
receipts and restart timings. The stop/start is pre-approved; tell the owner before doing it.

### O3 / O4 — observe the first and next advances

At the first hourly tick, retain `source retention committed` before rehash and the run's
`source retention` summary: epoch/boundary, pins, punched bytes/feed frames, proofs blanked,
wallets swapped out/waiting with reasons, wallets and trade ids drained, wallets still listed for
draining (expected `Some(0)`; `None` can indicate a cancelled or failed run, or a skip before
database work; distinguish these using `cancelled`, `skip_reason` and the logged error), skip
reason and elapsed time, plus every database hold's lock-time line, checked by hold kind against
the glossary's retention rehearsal and observation gates.
Verify the authority matches the published format-3 epoch, inventory the committed feed files,
measure allocated/net free-space change and copy latency, and inspect readiness/task health and
journal for serving-path `Erased`/`Retired`. Compare pre-advance Prepared/Final records and Supabase
`paper_fills` with post-advance state: every recorded Prepared/Final and every recorded `paper_fills`
`idempotency_key` must remain, with unchanged financial values; later activity is accounted for separately.
Before the first advance, record the pre-advance Prepared/Final identities and counts, the
Supabase `paper_fills` count and `idempotency_key` set with their financial values, and the current epoch;
a resumed observation continues from that record without resetting it. O3 passes only once the authority and checkpoint epochs match, the committed
feed inventory validates, the health and financial checks pass and the drain list is empty. A skip,
a pending epoch, an unfinished drain or a failed check is reported, keeps the issue open, and a
failure is fixed forward. After the canonical advance interval, the second advance must pass the same
checks for its epoch against a fresh pre-advance baseline recorded for that epoch as above (a resumed
observation continues from it without resetting it), and the two authorities' `advanced_at` values and
epoch history must show no advance
before the interval and exactly one at the next eligible hourly tick; record the disk/database trend, post
evidence and only then close the issue.
#602 and #619 close on merge; confirm the exit cap at the next restart.

### Recovery of a retained log

Loss/rejection of `.boot-checkpoint` alone is recoverable from the coherent authority, durable
receipts prefix, every verified pin and suffix through `retained_tail`; feed files are not rebuild
inputs. A rebuild verifies every pin before listening, so a missing/invalid `.retention`,
missing/invalid receipts prefix, corrupt pin or suffix, or suffix ending before `retained_tail`
refuses boot. With an epoch-matched checkpoint the boot listens first and verifies every pin after
listening: a failure is treated like a digest mismatch (invalidation and a critical failure), and the
restart's rebuild then refuses. Listening alone therefore does not prove the pins. Restore retained
evidence only from one coherent capture verified against the current financial, paper, live and
migration bindings; never roll those authorities back to make a capture fit, never restore individual
stale companions, and never delete receipts by hand. Before restart, with the service stopped: run
the quiesced recovery command above when it is required, then the compatible binary's
`--prepare-source-checkpoint --paper-state <installed-path>`, which verifies the retained tail, every
pin and the open continuations; require it to succeed, its retention epoch to match the authority and
the fence to be installed. Check the restored inventory and its bindings against current financial,
paper, live and migration state separately: preparation success alone does not certify capture
compatibility. Any failed check keeps the service stopped; fix forward. Rebind moved captures with the existing
migration-path rebinder; do not rewrite logs or offsets. Only an incomplete final append beyond
`retained_tail` may be repaired automatically.

For quarantine status 78, disable/stop, confirm process exit, finish/terminate preparations and
clear the census before the quiesced recovery command above. Recovery preserves the fence and
receipts prefix, and syncs visible record state before removing checkpoint state. Preserve the
retention authority and committed feed files. An authority committed before checkpoint publication
is finished first under the same pauses: complete its directory sync, publish its matching format-3
checkpoint, repeat idempotent punches and fsync. Startup never advances the boundary. Fix forward
with a compatible binary; never return to 6e09b86 after the fence or restore stale financial state.
