# 26 — Data Refresh and Re-optimization Runbook

Step-by-step operational procedures for (1) backfilling trade data for the wallets
already in the pile and (2) re-ranking the universe and publishing the result the
paper trader follows.

This is the **operational how-to** for the single ranking pipeline (issue #370):
`scripts/rank_and_push.sh` refreshes data, ranks the full trade universe, reranks,
and publishes to Supabase `latest_ranking`, which `pe-service` reads.

> **Golden rule — this all runs on the machine that holds `wallet_cache.db`.**
> The cache is multi-GB (≈360 GB) and lives on the local/analysis box, not the
> paper-trading VPS. The pipeline publishes its result to Supabase `latest_ranking`;
> the VPS `pe-service` reads that table on an interval — there is **no** watchlist file
> to `scp`, and `pe-service` has **no** seed/leaderboard fallback (Supabase is the sole
> wallet source, #370/#379). Do not run these procedures on the VPS.

On Forge, `~/prediction-markets` links to `/mnt/storage/prediction-markets`.

## Prerequisites

```bash
# Build from the prepared release checkout, separate from the installed checkout.
# Finish before draining; install through the release procedure below.
cargo build --release -p pe-bootstrap
```

- **DB path.** Every command points at `data/wallet_cache.db`. `pe-bootstrap`
  defaults `cache_path` to `wallet_cache.db` (`crates/bootstrap/src/config.rs:469`),
  so either pass a config TOML with `cache_path = "data/wallet_cache.db"` or set
  `PE_BOOTSTRAP_CACHE_PATH=data/wallet_cache.db` (`rank_and_push.sh` exports this for you).
- **SQLite scratch space (`SQLITE_TMPDIR`).** Bundled SQLite writes its working files —
  the `VACUUM` temp database and the external-sort spill of every `CREATE INDEX` on a
  large table and of the payout install — into the system temp directory, NOT beside the cache. On a host whose
  root filesystem is a different (smaller, or failure-prone) device than the cache
  volume, point `SQLITE_TMPDIR` at a writable directory on the CACHE volume, e.g.
  `SQLITE_TMPDIR=/mnt/t7/sqlite-tmp` in `.env` on Forge (the wrapper exports its whole `.env` to
  every stage). Proven necessary on 2026-08-27: forge's root SD card remounted
  read-only during a historical operator-authorized purge. Because the default temp dir
  lived there, that bulk purge's `VACUUM` and index rebuild both failed while the deletes
  (which write only to the cache volume) succeeded — leaving 38.5 GiB of unreclaimed free
  pages, an absent `trades` index, and a subsequent cycle that silently paid a multi-hour
  rebuild.
  Symptom to recognize: `sqlite: unable to open database file` from a stage whose cache
  path is demonstrably writable.
- **Immutable reads.** Use `immutable=1` only for stopped or fixed copies without
  uncheckpointed writes. A running candidate requires an ordinary read-only connection.
- **Wallet-cache memory.** The operator knobs and defaults are in
  [Bootstrap defaults](_GLOSSARY.md#bootstrap-defaults-pe-bootstrap) and apply to
  writable `WalletCache` opens and activity collector writers in legacy, fresh and
  bulk modes, including resume. The effective
  [mmap ceiling](https://www.sqlite.org/pragma.html#pragma_mmap_size) is capped by
  bundled SQLite's platform/build limit (or zero when mmap is unavailable), so use
  the writer's `wallet cache: connection tuning applied` log rather than assuming
  the requested size was granted.
- **Market resolutions (no RPC).** The Polymarket CLOB `/markets?closed=true`
  listing is the sole payout-resolution source (#369; key-free). Gamma supplies
  schedules, event mappings, liquidity, and mark-price inputs, never payouts.
  No Polygon RPC / Alchemy provider is required.
- **Supabase + Python.** `.env` must carry `SUPABASE_URL` + `SUPABASE_SECRET_KEY`
  (the push reads them). `rank_and_push.sh` selects its own interpreter so the documented
  one-line command is independent of an interactive shell's `PATH`: `PE_PYTHON` (an
  executable-path override) → `.venv-analysis/bin/python3` → `.venv/bin/python3`. It does
  not silently use the system `python3`. For the Python 3.11 analysis environment and CI,
  install `scripts/requirements.txt` into one of those repository environments. Forge runs
  Python 3.14, for which that file's `duckdb==1.3.2` has no wheel: keep its checkout's working
  `.venv` (numpy, pandas, duckdb 1.4.5 and their dependencies) and give a second checkout that
  exact set ("15/5-minute loop" below), also when the wrapper's remediation message names
  `scripts/requirements.txt`. Before taking the PID lock, creating a run directory, or refreshing
  the cache, the wrapper imports its required modules and exits with remediation instructions if
  the environment is incomplete. Schema one retains `engine=auto` with its SQLite fallback;
  schema two requires the verified Parquet/DuckDB path and rejects SQLite.

---

## Forge release deployment and rollback

Use this one procedure to install or roll back any Forge binary/checkout release. It retains the
configured writer tuning and requires no service restart. Emergency stop is incident control, not
deployment.

One operator owns a resumable deployment record containing completed steps, the original
pre-drain run intent and enablement, target checkout/binary identities, the prior rollback
binary/checkout pair, and cycle/pending/request identities. Preserve other operators' pause
records and all user work. Resume an interrupted deployment from its recorded step.

**Classifier-6 / format-3 release boundary (#739).** Install the first release only with the
loop flag `stop`, the unit inactive, no cycle and no pending or durable unconsumed request.
Record checkout/tree and binary identities. Pre-release classifier-3 requests belong to the prior
release: finish them there before crossing the boundary. The shared authenticated version-1 loader
still reads them for retention, but new publication refuses requests without `classifier_version`
before RPC, and activation/restore refuse classifier-3 candidates. The
[catch-up procedure](#classifier-6-catch-up-and-coordinated-release-739) keeps the restored pause
intent stopped until its explicit owner-consent points.

1. Prepare the combined release while work continues. Finish verification and building before
   pausing; keep the release executable separate from the installed executable.
2. Record the operator's run intent and enablement before changing them, then atomically set
   `data/eval-results/rank_and_push.loop` to `stop` using the existing temporary-file/rename pattern.
3. Let the current attempt finish or fail. Successful publication, exit 75 and a zero-price
   failure are valid stopped-attempt boundaries for compatible releases. At those boundaries recovery pointers need
   not be cleared except at the first classifier-6 boundary above.
   A fee refusal during a deployment drain or recurring after the permitted retry is a valid
   boundary once the [unprepared-candidate recovery procedure](#recovery-and-damage-boundaries)
   clears the cycle under the deployment's recorded pause (step 6). Verify the cycle pointer,
   pending pointer and that cycle's durable request are absent, then carry the same pause through
   the compatible pair swap and restore.
4. Verify no loop, wrapper, bootstrap or ranking descendants remain, and that the loop, one-shot
   and relevant cache mutation locks are free, including the candidate's actual physical path.
   Keep lock inodes; old PID text does not prove ownership.
5. Preserve fixed/prior/candidate files, committed WAL, cycle and pending pointers, configuration,
   generations, receipts and artifacts. Replay a compatible prepared publication request unchanged;
   never rebuild it from the new clock, cache or code revision. A pre-release request stays with
   its prior release; the tested branch-to-main handoff retains its format-3 request.
6. With two checkouts ("Second loop" below), set `PE_FORGE_CHECKOUT` to the checkout being deployed for
   every `status`, `pause` and `restore` of this procedure: the helper selects its checkout and unit
   from that setting (default `$HOME/prediction-markets`), never from the working directory.
   Run `bash scripts/deploy/forge_pause.sh status` first. Invoke `pause` and `restore` only when
   no pause record exists, or when the record belongs to this deployment's interrupted procedure:
   its `recorded_at` must match the deployment record. If another operator's record exists or
   ownership is unknown, preserve the record and paused state and obtain an explicit handoff.
   The helper's `pause` reuses an existing record and `restore` consumes it. Then run
   `bash scripts/deploy/forge_pause.sh pause` and require `status` to report `paused_complete`.
   A `status` or `pause` whose process probe itself fails exits nonzero instead of reporting no
   cycle descendant; treat it as not drained. Record the helper's `recorded_at` in the deployment
   record. Preserve the prior binary once,
   atomically replace the executable, install the matching checkout, and verify both identities.
   Installation is the operator step between `pause` and `restore`; the helper has no `install`
   command. A partial binary/checkout pair stays paused. Do not overwrite the original rollback
   backup when resuming an interrupted installation.
7. Run `bash scripts/deploy/forge_pause.sh restore`, consuming only this deployment's record,
   then explicitly reinstate the recorded **pre-drain run intent** and enablement: pause observed
   `stop`/inactive after draining. Verify that a running loop resumes the retained prepared
   request first, otherwise the retained cycle. A recorded stopped intent stays stopped.

Verify installed checkout/binary identities, retained-cycle recovery, exact publication and
successor creation. Observe the first three ordinary publications and the existing
batch-application, membership-policy and service-health checks while the loop runs. Record
same-revision stage durations, source ages and publication cadence; no total saving is projected.

Rollback reinstalls the recorded prior binary/checkout pair through these same seven steps,
retaining cache state, recovery evidence and published batches. The target pair must support any
unfinished bulk root and recorded parser/classifier contracts.
For #739, rollback to the prior pair (`aaf185d`) is available only before the first format-3
request is prepared: prove inactivity and no request, abandon the unprepared candidate through
[recovery](#recovery-and-damage-boundaries), and keep the installed generation-8 format-2 cache and
published batch 86. From the first format-3 preparation onward, keep a format-3-capable release and
fix forward. Never downgrade a format-3 cache in place. Supabase's additive objects remain installed;
`cache-restore-prior` is paused integrity recovery, not release rollback.

For #926, the prior binary rejects a receipt whose cursor window holds only foreign-wallet
evidence. Once the new binary writes one, roll back only by abandoning the unprepared candidate
through [recovery](#recovery-and-damage-boundaries) before reinstalling the prior pair; after
preparation, keep a release that reads them and fix forward.

For #784, install at a clean publication boundary (no cycle pointer or request). While still paused,
run the installed `market-scope` once into a scratch file and record Forge's duration, retries and
peak memory. Rollback reinstalls the recorded prior pair; its next cycle ranks every market at the
5% fee again, so follow the oracle-rollback note below to publish a newer batch.

For #747, install on Forge only after pe-service runs a build containing #747: an older service
classes a copied listing's `CausalAmbiguity` as a shared failure and aborts the admission attempt
(`watchlist_admission.rs`), so record the running service revision in the deployment record first.
The prior binary rejects multi-window, shortened and resumed receipts. The first new
generation can write these shapes. Before preparing a candidate holding them, prove inactivity and
no request, abandon the unprepared candidate through [recovery](#recovery-and-damage-boundaries),
and reinstall the prior binary/checkout pair. After preparation, retain a release that reads them
and fix forward; never downgrade that cache in place.

### Large-wallet collection progress (#747, AC9)

The post-COMMIT `activity wallet excluded from generation` warning records `commit_ms` from before
BEGIN through the COMMIT return, including any automatic checkpoint, and physical `rows_deleted`
and `rows_inserted`. Record these fields for tracked partial commits. The collection run summary
reports physical write counts for successfully committed wallets; rolled-back wallets contribute
zero. Its fetch/writer completion and final-drain times measure invocation progress, not individual
wallet commit service time. `producer_blocked_ms` sums wallet send waits, which can overlap; it
measures neither writer service time nor elapsed wall-clock blockage. Receipt-proved source rows
measure acquired coverage, not physical writes: a full read can keep most fetched rows in place.

Keep one resumable operator record across cycles for wallets logged with `acquisition budget
exhausted` or holding partial receipts, until their first successful finalize or a documented
existing unreadable-row/aggregation exclusion. Run this read-only query against each cycle's cache,
replacing the tracked-wallet `VALUES` with the record's wallet set. It reports receipt-proved source
rows, separately from inserted-row changes; empty proved windows advance the frontier too.

```sql
WITH tracked(wallet_hex) AS (VALUES ('0xTRACKED_WALLET')),
head(generation) AS (SELECT MAX(generation) FROM activity_coverage_manifests_v2),
receipts AS (
  SELECT r.wallet_hex, r.generation, r.fixed_end_unix AS frozen_end,
         json_extract(r.acquisition_json, '$.version') AS acquisition_version,
         json_extract(r.acquisition_json, '$.mode') AS mode,
         json_extract(r.acquisition_json, '$.start_exclusive') AS start,
         json_extract(r.acquisition_json, '$.fixed_end_unix') AS acquired_end,
         json_extract(r.acquisition_json, '$.aggregation_status') AS aggregation_status,
         json_extract(r.acquisition_json, '$.exclusion_reason') AS reason,
         json_extract(r.acquisition_json, '$.fetched_source_row_count') AS proved_source_rows,
         json_extract(r.acquisition_json, '$.disposition') AS disposition
  FROM activity_wallet_coverage_staging_v2 r JOIN tracked USING (wallet_hex)
)
SELECT wallet_hex, generation, frozen_end, mode, start, reason,
       CASE WHEN acquisition_version IN (3, 4) AND disposition = 'excluded'
                 AND reason = 'acquisition_failure'
            THEN CASE WHEN aggregation_status = 'complete' THEN acquired_end ELSE start END
            ELSE NULL END AS continuation_frontier,
       CASE WHEN acquisition_version IN (3, 4) AND disposition = 'excluded'
                 AND reason = 'acquisition_failure' AND aggregation_status = 'not_attempted'
                 AND mode = 'full' THEN 1 ELSE 0 END AS restarts_full,
       proved_source_rows,
       disposition = 'complete' AS head_receipt_complete
FROM receipts JOIN head USING (generation) ORDER BY wallet_hex;
```

Record frozen end, mode, start, reason, frontier and full restarts, proved source rows, and head
completeness every cycle. A `cross_boundary_collision` reason followed by a `full` read from start 0
is a restart; a wallet that restarts again at the same frontier is escalated to the owner.
A complete receipt has no continuation; record its acquired end as the completion frontier.
`E − frontier` and sampled raw-row arrival estimates diagnose stalls only, never decide pass/fail.
Bind every observation to generation, stage PID and binary revision. Reuse the read-only
[memory sampling procedure](#wallet-cache-tuning-measurement-and-rollback-606) every 30 seconds for
`cache-populate-activity-v2` and `cache-finalize-v2`, including `VmHWM`; do not reuse its trade-row rules.
Every tracked wallet must advance by a proved window each cycle. Collection `MemAvailable` must be
at least 4,500,000,000 B; finalize's last sampled `VmHWM` at most 10,552,823,808 B and minimum
`MemAvailable` at least 5,517,873,152 B. These are sampled extrema and the finalize lines are a
no-regression gate, not demonstrated margin. Record every failed observation, its cause and explicit
resolution by later wallet advance/completion or existing exclusion, or a later passing measurement
of the same memory stage. The first cycle must add no error class. Keep the issue open until no
wallet remains tracked, all failed observations are resolved, and three ordinary publications pass
the existing batch-application, membership-policy and service-health checks.

## Wallet-cache tuning measurement and rollback (#606)

Run this comparison on Forge through the existing
[systemd loop lifecycle](#continuous-forge-supervisor), using the defaults in
[Bootstrap defaults](_GLOSSARY.md#bootstrap-defaults-pe-bootstrap) for the candidate.
The tuning also applies to activity collector writers, including resume. Per-wallet
commits, `synchronous=FULL`, WAL and index maintenance remain unchanged. No automatic
memory sizing is performed.

1. Record the installed binary/checkout identities and retain the current `.env` as
   the measurement baseline; the [release procedure](#forge-release-deployment-and-rollback)
   owns its rollback backup. The historical baseline used `c1cdf82`. Record baseline pragmas as
   **SQLite defaults (no pragma set by the binary, `cache.rs:95–96` at `c1cdf82`)**;
   a fresh read-only Python connection's cache/mmap pragmas are not the writer's view.
2. Measure two 10-minute windows per binary, on the same cache generation and the
   same cycle kind (`cycle-resume`). Select the `backfill` stage child from
   `pgrep -x pe-bootstrap`, checking `/proc/<pid>/cmdline` for `backfill`. Retain
   the PID, binary identity, cache generation, cycle log and window timestamps;
   discard a window if that stage exits or its PID changes.
3. At each window's start/end, query `select max(rowid) from trades` through a
   read-only Python SQLite connection. Its delta is inserted rows. Record the
   `/proc/<pid>/io` `read_bytes` and `write_bytes` deltas. Every 30 seconds sample
   `/proc/<pid>/status` `VmRSS` and `/proc/meminfo` `MemAvailable`; retain the
   sampled RSS peak and available-memory minimum. Read bytes per 1,000 inserted
   rows is `1000 * read_bytes_delta / inserted_rows`; zero inserted rows makes
   the window inconclusive and requires a repeat. Do not report pages/s.
4. Install the candidate binary/checkout pair with the
   [release procedure](#forge-release-deployment-and-rollback), retaining the configured `.env`.
   Retain the new writer log's `requested_cache_kib`, `effective_cache_kib`,
   `requested_mmap_bytes` and `effective_mmap_bytes` for each candidate window;
   cache KiB values use SQLite's negative-KiB convention. Success requires lower
   read bytes per 1,000 inserted rows than baseline with `MemAvailable` never
   below **2 GiB**.
5. If `MemAvailable` falls below that floor or any `MemoryPressure`/OOM kernel
   line occurs during measurement, restore the recorded prior binary/checkout pair and `.env`
   through the [same release procedure](#forge-release-deployment-and-rollback).
   Keep the cache generation and recovery pointers.

## Part 1 — Historical schema-one backfill (retired #842)

This section records the retired writer's contracts and rollout evidence. Its v1 acquisition,
cold probe and wallet-history auditor are removed; these commands are no longer operating
procedures. `fetch`, `backfill`, `all`, no-argument and positional-TOML invocations fail before
opening or creating a cache, including `all --create-cache`. Use the
[seeded schema-two procedure](#155-minute-loop-seeded-cache-switch-and-revert) with its
complete seed file, verified finalized format-three drops source and capacity prerequisites.
`classify-infra` remains operator-only and unchanged; existing infra marks remain permanent.

**Goal:** bring trade history, resolutions, and event mappings current for the
wallets **already** marked tradeable in the pile, *without* discovering or adding
any new wallets.

### What this does and does not do

`pe-bootstrap backfill` selects active, non-infrastructure wallets through
`active_tradeable_wallets`. A marked wallet is due regardless of its previous
fetch stamp; otherwise the existing staleness rule applies. The timeout and
concurrency defaults are unchanged (see [bootstrap defaults](_GLOSSARY.md#bootstrap-defaults-pe-bootstrap)).

Each wallet walk samples one frozen bound, `hi = now - ACTIVITY_SETTLE_LAG_SECS`.
Every request uses DESC order and an explicit upper bound no greater than `hi`.
Backward requests also carry `start=1` to avoid the venue's default history window.
The cache stores a durable closed interval
`[backward_floor_unix, forward_frontier_unix]`:

- Backward pages commit the rows strictly above their minimum second `m` and
  `floor=m+1` together, then acquire **all** of second `m` and commit its rows
  with `floor=m`. Cancellation between these transactions resumes at `m`.
  Short or empty terminal pages record floor 1. Empty or wholly unconvertible
  pieces still advance coverage; stored `MIN(timestamp_unix)` is not a cursor.
- Forward acquisition scans upward from the persisted frontier. Its first window
  is one second wide; later widths target `FORWARD_WINDOW_TARGET_ROWS` using
  **raw** response density, with at most eightfold growth, the canonical maximum
  width, and eightfold shrinkage on saturation. Each complete window commits its
  rows and frontier in one transaction. There is no known-ID early stop.
- Before acquisition, `begin_walk` upserts `backfill_partial=1`, seeding a NULL
  frontier from `min(entry_max, hi+1)-1` on both insert and update. Legacy cached
  maxima are therefore re-covered for same-second siblings. A wallet without a
  pile row is supported; its new row defaults inactive. No history means no seed;
  the first cold backward commit establishes frontier `hi`. Persisted coverage
  is retained even when the trade table is empty.
- Timeout, transport/JSON/conversion-boundary errors, saturation of a single
  second, or failed transactions leave earlier committed pieces intact. The
  wallet remains partial, its old stamp is unchanged, and logs report durable
  transaction progress. Finalization clears the marker, extends the frontier to
  at least `hi`, and optionally stamps success in one transaction. Failure to
  finalize is a failed wallet, including when stamping is disabled. Cold-empty
  completion is valid: marker zero, defined frontier, no trade rows.

Durability is **per completed backward piece or forward window transaction**, not
per HTTP response. One interrupted window loses its buffered work. At the
inclusive offset ceiling a window requires at most eleven page responses; a
saturated attempt commits nothing. If a budget cannot complete a dense first
second, that bounded attempt repeats next cycle. Progress across interruptions
requires at least one completed window per walk; there is no promise of eventual
completion. A durable in-flight-window checkpoint was deliberately excluded.

The interval certifies what covering requests acquired, not that every returned
row is retained. Schema one still rejects individual trades during conversion
(zero/negative size, quantity overflow, unknown side, invalid price/timestamp),
while malformed DTO fields reject an entire page. It also keys `trades` on
`source_trade_id=transactionHash` alone: counterparties in different wallets and
distinct trades sharing a hash collide under `INSERT OR IGNORE`. Schema-two
identity repair remains outside this change.

Marker zero additionally establishes that the backward phase exhausted available
history, so **requested coverage** extends from the beginning of history through
the frontier. During a cold partial walk, history below the floor remains
unacquired even though the frontier is already set. The coverage pair moves only
outward under the walker. Inherited history below a legacy seeded anchor is not
retrospectively re-queried or proven settled. Pre-#609 holes below that anchor and
rows first becoming visible after their crossing request are outside this
coverage guarantee. The settle lag applies to normalized integer timestamps;
at `t=hi`, the bucket `[t,t+1)` has been closed one second less than the lag.
The stricter bucket-end reading would require subtracting one additional second;
this implementation uses the approved timestamp discipline. The next crossing is
on the wallet's next **due walk**, governed by staleness, not the loop's success
wait. No immutable activity-bucket closure is promised by the venue.

Every wallet with zero stored trades receives the settled-head infra probe,
including a previously completed empty wallet. Classification precedes inserts;
probe rows are discarded and infra classification preserves the prior stamp,
even a non-NULL stamp from an earlier empty success. Two verdict changes are
accepted: the settled head can be sparser than the previously unbounded newest
head, and a timed-out walk that retained a sparse page is no longer cold on retry
and therefore does not re-probe a newly dense head. No persistent probe lifecycle
was added.

Schema-one production Python ranking and newly prepared database-backed
publications exclude **all** marked wallets before truncation, including inactive
wallets and retained-CSV `--skip-rank` publications. Wallets without a pile row
and unmarked legacy wallets remain eligible. Saved publication requests remain
immutable on resume. The cycle fingerprint includes the full marked set; the
`unchanged` guard reads current state and refuses only while active,
non-infrastructure marked wallets remain retryable. Activating an inactive marked
wallet deliberately makes it retryable while it stays excluded.

The single `run_ranking_stage` policy owner interprets schema-one exit 76 (empty
universe, summaries, eligible set, edge floor, candidates or publication; also
**global trade staleness**) as 75 while retryable partial wallets currently exist,
and as 1 otherwise. It reads the database after refresh, independently of the
frozen manifest, including resumed cycles. No request is persisted for these
refusals; the loop retains the logical-cycle pointer and retries backfill.
Other failures, including resolution/CLOB freshness and stored publication hash
mismatches, retain their existing exit codes. Schema two is unchanged.

Coverage reports count partial histories as incomplete even with prior stamps.
Both purge rules protect marked wallets, including a retained loser CSV; the
rule-B selector also guards independently. Retroactive infra classification
excludes them in preview and apply mode. Stamp seeding and raw trade readers are
unchanged. The exclusion guarantee is scoped to the production Python ranking
pipeline: offline watchlist/backtest consumers may incorporate retained partial
history. The production service continues to bootstrap from Supabase only.

Backfill also refreshes configured resolutions and schedules. It does not perform
new wallet discovery; it may activate existing pile wallets under the existing
activation policy. Event mappings are refreshed by the separate `events` command.

### #608/#609 rollout, acceptance and rollback on Forge

Use the [release procedure](#forge-release-deployment-and-rollback) for installation
and rollback of the matching binary/Python checkout pair. Both public writable openers delegate
to `open_with_tuning`, whose
schema-one migration installs the marker and two nullable coverage columns without
changing #606 tuning. `capture` runs before the first writable open and tolerates
missing columns; `winner-discovery` is the cycle's first writable opener.

Before deployment freeze the active zero-trade cohort on Forge and retain its
hash outside the repository:

```bash
sqlite3 -readonly data/wallet_cache.db 'SELECT a.wallet_hex FROM active_tradeable_wallets a LEFT JOIN trades t ON t.wallet_hex = a.wallet_hex WHERE t.wallet_hex IS NULL ORDER BY 1;' > ~/608-cohort.txt
sha256sum ~/608-cohort.txt
```

Record each wallet's disposition for the first three cycles: not due (unmarked,
fresh stamp, unchanged rows), partial/retryable (non-decreasing acquired rows and
frontier, still selected), completed empty (marker zero, stamp/frontier, zero
rows), completed nonempty (marker zero, stamp/frontier, positive rows), or infra
(discarded probe, preserved prior stamp, excluded from completion/retry assertions).
No cohort wallet's acquired row count may decrease. Every marked **active,
non-infrastructure** wallet must be re-selected. Universal completion is not the
gate: each wallet must match its disposition.

The read-only `audit_wallet_history.py` v1 harness and its DTO parity corpus were
retired in #842. Historical acceptance compared completed nonempty cohort wallets at a
cutoff no later than the stored frontier, requiring an empty symmetric transaction-ID
difference and preserving collision evidence. Recorded v1 receipt/frozen-payload
verification remains available; no replacement acquisition audit is introduced here.

**Historical writer compatibility:** the release procedure restores a matching binary/checkout
pair; the following describes the old writer's behavior.
The old writer never updates the new columns, so marked histories remain
quarantined and become retryable as soon as the corrected binary returns.
If the old writer appended above an established frontier with #609 gaps, the
corrected walker repairs them from that frontier. Exception: rollback after a
cold NULL-anchor `begin_walk` but before the first coverage commit leaves no
established frontier. If the old writer then builds gapped history, restoring the
corrected binary seeds from cached bounds and may inherit those holes; use the
re-walk lever or accept the documented legacy limitation. Never clear a marker
by hand from an old success stamp.

**Historical Python compatibility:** an older checkout can expose retained partial histories to ranking.
Keep the filter or explicitly accept that visibility and use the
[published-batch recovery](#part-2--rank-and-publish-the-one-command) procedure if
necessary. Replay impact: none; this is the schema-one research cache and ranking
universe, with no live trading mutation.

**Operator re-walk lever**, with the loop stopped:

```sql
UPDATE wallets SET forward_frontier_unix = 0, backward_floor_unix = 1,
    backfill_partial = 1 WHERE wallet_hex = :w;
```

This deliberately resets coverage to the empty interval and is the sole exception
to outward-only bounds; it bypasses the walker guard. The marker schedules a walk
only for an active, non-infrastructure wallet. Do not seed from stored `MIN` or
`MIN-1`: that can skip same-second siblings or claim beyond the next frozen bound.
The backward phase issues no request and forward acquisition covers `[1,hi]`,
then later walks extend as time advances. A cached trade above `hi` neither blocks
correct finalization nor authorizes a request above it. Automated repair at scale
remains outside scope (#595 census).

### Commands

```bash
# 1. Refresh stale active-wallet trades; configured resolution refreshes full-walk CLOB.
PE_BOOTSTRAP_CACHE_PATH=data/wallet_cache.db \
  ./target/release/pe-bootstrap backfill

# 2. Refresh condition→event mappings (needed by the ranker's
#    distinct-events eligibility gate; backfill does not cover this).
PE_BOOTSTRAP_CACHE_PATH=data/wallet_cache.db \
  ./target/release/pe-bootstrap events

# 3. (Optional) Run the full CLOB resolution re-walk explicitly.
PE_BOOTSTRAP_CACHE_PATH=data/wallet_cache.db \
PE_BOOTSTRAP_FETCH_RESOLUTIONS=1 \
  ./target/release/pe-bootstrap resolutions

# 4. Backfill scheduled end_date for resolved markets missing a schedule row
#    (RPC-free; Gamma &closed=true). Required for any time-to-resolution analysis —
#    without it the TTR filter must fall back to on-chain resolved_at, which LEAKS
#    future info (see the end_date-coverage note below). Idempotent; safe to re-run.
PE_BOOTSTRAP_CACHE_PATH=data/wallet_cache.db \
  ./target/release/pe-bootstrap schedules
```

> **end_date coverage note (look-ahead safety).** Any "time-to-resolution" / expiry
> analysis must reference the *scheduled* `market_schedules.end_date_unix` (known at
> entry), never `market_resolutions.resolved_at_unix` (on-chain settlement, known only
> *after* the fact). Using `resolved_at` as the cutoff admits post-event and
> early-resolution trades and inflates edge (verified 2026-06-05: on markets with both
> refs, the resolved_at cutoff added 43% "leaked-in" positions and flipped population
> edge −1.8% → 0). Closed markets never fetched while open have no schedule row, so
> stages 6d/6f miss them; **step 4 (`pe-bootstrap schedules`, stage 6g)** backfills them
> via Gamma `&closed=true`. For a large one-time backlog, `scripts/backfill_end_dates.py`
> does the same via batched requests (~1200 markets/s vs the Rust per-ID ~20 req/s).
> The 2026-06-05 backfill lifted resolved-market `end_date` coverage 45% → 90%; the
> residual ~10% are markets Gamma no longer lists (exclude them — never fall back to
> `resolved_at`).

> **Gamma/CLOB UA + batching (issue #382 Phase-0 live probe, `scripts/probe_gamma_ua.py`, 2026-06-20).**
> Tier-1 matrix against live Gamma `/markets` and CLOB `/markets`:
> - **The 403 gate is the literal `Python-urllib/*` default User-Agent, not "missing browser UA".**
>   `&closed=true` returned 200 for a *headerless* request (a bare `reqwest::Client`, = the shipped
>   Rust clients), an empty UA, a product UA (`prediction-edge/1.0`), and a browser UA — and 403
>   **only** for `Python-urllib/3.11`. So `pe-bootstrap`'s CLOB closed walk and the service CLOB
>   resolution poller (both UA-less) do **not** 403; transport was healthy during the 2026-06-24
>   through 2026-08-21 cursor-wedge incident, while repeat resolution ingestion was not. The proven
>   scripts' "browser UA required (else 403)" note is correct only because `urllib` auto-injects the
>   blocklisted `Python-urllib` UA — any non-bot UA (or none) works.
> - **Repeat-key batching works for BOTH variants.** `?condition_ids=A&condition_ids=B…&limit=500`
>   returned 50/50 (open, plain) and 100/100 (open) with clean demux-by-`conditionId` and no
>   cross-market leak; the `&closed=true` variant likewise (35/50, the 15 omitted are markets Gamma
>   no longer lists, not truncation). Comma-separated joining returns 0 — repeat-key is mandatory.
>   Observed cap ≥ 100; default `gamma_batch_size` stays 50 (`_GLOSSARY.md`).
> - This unblocks a shared batched Gamma client (~60× the per-ID ~20 req/s) across `pe-bootstrap`,
>   `pe-service` and bootstrap metadata paths — including the *open* passes, which the stale
>   `crates/bootstrap/src/gamma.rs:5-6` "batching fails silently" comment wrongly excludes.

**Exit codes** (a vocabulary — each `pe-bootstrap` subcommand emits a subset):
`0` = success, `1` = permanent failure, `2` = partial (durable soft-fail — safe
to re-run; it retries the failures), `75` = temporary failure (a bounded
retryable operation exhausted its in-process retries; the production loop
supervisor retries the cycle — currently emitted by `events` and `resolutions`).
Add `--strict` to turn a partial into a fatal if you want CI-style hard failure.

### Verify the backfill landed

```bash
sqlite3 data/wallet_cache.db "
  SELECT COUNT(*) AS active_wallets FROM active_tradeable_wallets;
  SELECT COUNT(*) AS trades_total   FROM trades;
  SELECT COUNT(*) AS resolved_mkts  FROM market_resolutions WHERE winning_outcome_id IS NOT NULL;
  SELECT datetime(MAX(timestamp_unix),'unixepoch') AS newest_trade FROM trades;
"
```

`newest_trade` should be within the last day or two. If `resolved_mkts` is low
relative to the markets your wallets traded, re-run step 3 (the CLOB resolution
walk — no RPC required, #369/#372).

> **Backfill before pushing (issue #350 WS3).** The Supabase upload
> (`scripts/push_ranking_to_supabase.py`, invoked by `scripts/rank_and_push.sh`)
> now enforces three same-bound freshness probes. With `--db data/wallet_cache.db`
> (always passed by `rank_and_push.sh`) it **aborts the push** (non-zero exit, no
> Supabase write) unless the cache's global `MAX(trades.timestamp_unix)`, global
> `MAX(market_resolutions.fetched_at_unix)`, and completed CLOB sweep marker are
> all fresh under `--max-cache-staleness-hours`. Completion requires a present
> `source_cursor['clob_closed']` row with `value=''`; a missing, non-empty, or
> stale row fails closed. It also:
> - **drops wallets** with no cached trade in the last `--active-window-hours`
>   (`upload_active_window_hours` = 72) so idle wallets never reach the live set
>   (the dropped count is logged; the comparison is case-insensitive).
>
> Each ranking row also carries `last_trade_unix` — the wallet's real last on-chain
> trade time — which seeds `pe-service`'s poll cursor and inactivity clock at admission.
> Service bench reads exclude only a missing ranked value; present values have no age bound.
> Inactivity belongs to the knockout from the activity clock, as defined by the
> [Live wallet source](_GLOSSARY.md#live-wallet-source-supabase-ranking-handoff-issue-339).
> The ranked timestamp is a push-time snapshot of the cache; backfilling immediately before
> the push is mandatory. The upload-time activity filter above remains separate.
>
> Because these checks read `wallet_cache.db`, **run Part 1 (backfill) immediately
> before Part 2's ranking push.** A stale cache would otherwise filter out every
> wallet, leaving the live ranking empty — the abort guard turns that silent
> failure into a loud one.

---

## Part 2 — Rank and publish (the one command)

**Goal:** re-rank the universe and publish the result to Supabase `latest_ranking`,
which `pe-service` reads. There is exactly one ranker
(`scripts/rank_72hr_buyandhold.py`); pass-2 (`latency_shift_rerank.py`) reranks; the
push (`scripts/push_ranking_to_supabase.py`) publishes (#370).

```bash
# The single one-shot entry point. Zero args. Runs on the cache box.
bash scripts/rank_and_push.sh
```

The installed schema-two path runs the [private-candidate sequence](#fresh-private-candidate-cycles-and-the-scheduled-schema-two-lane-588-648):
stage → deferred discovery → controlled activation → activity → payout → finalize,
then export, rank and exact-request publication. Leaderboard depth must be zero; datadash
and participant discovery retain their recorded contracts. Ever-infra exclusion remains
unchanged. The wrapper never purges automatically.

When both discovery and backfill are skipped, Step 0 is a no-op before lane dispatch.
This preserves pending publication recovery and pure re-push. A schema-one, non-cutover
invocation that would execute discovery or backfill exits 2 with an explicit FATAL (#842),
stopping the supervisor. Skip flags and recorded lane/manifest/resume keys stay unchanged.

For an eligible schema-two attempt (both candidate and prior absent), winner collection starts
beside cache staging, then joins after staging/migration and the activation-batch probe. Apply
binds raw participant coverage under the candidate lock before its writable opener and retains
ordinary source commit order. A collector failure or apply exit 77 falls back to ordinary discovery;
other apply exits retain ordinary status mapping. Existing candidates, prior-backed attempts,
bulk-root resumes and publication recovery retain their established paths. The collector's
`--not-before` is the frozen window end plus fill window, so coverage reaches the print tail even
when a run crosses UTC midnight. Spools and abandoned temporary files remain with each attempt's
cycle evidence; later attempts choose new names. See [discovery modes and journal evidence](27-WINNER-DISCOVERY-RUNBOOK.md#collection-beside-staging-c9).

Each ranking run, resumes included, runs `pe-bootstrap market-scope`: Gamma's
15-minute series and their events ending at or after the window start minus one day, about 1,350 requests at ≤ 2/s (14 min on the dev box), written to
`market_scope.json` in the run directory ([`ranker_market_scope`](_GLOSSARY.md#ranker-market-scope),
#784); events whose own slug fails gate F's rule stay out and are listed as `excluded_events` (#892). A release that
changes this rule also checks its first cycle as #892's AC7 states: every observed test or slugless event excluded and
none of their ids kept, the exclusions compared with the 2026-11-23 incident census and between the participant audit
and the ranking scope (series, floors and acquisition windows recorded; every difference explained, any unexplained one
failing the release), the batch published with its standard checks, then the three ordinary publications above. The legacy lanes run it after refresh. The fresh lane starts it beside activity collection,
right after the candidate targets, and joins it before the cutover checks and export with the same
exit handling, so its Gamma snapshot is taken when collection starts, still after the window end. **Stage 1** ranks the full trade universe (`--universe-from-trades` — have-data ⇒
in-universe), scoring only first entries in the scope's markets. Schema two exports every
certified first-entry position in the ranking window without a leader-price, horizon or
statistical pre-gate. **Stage 2** joins candidate capture after export, then runs export-bound
`cache-finalize-v2 --stage-record --ready-file` in the background. Pass one starts after its
post-close readiness marker and runs beside the whole-cache hash; pass two waits for both.
Pass two prices the first eligible
fee-paying first-entry print second on each market/outcome, using the highest price in that
second and the canonical cushion. The [match-time fee schedule](_GLOSSARY.md#ranker-fee-rate)
supplies the post-cut rates for [fee labels](_GLOSSARY.md#ranking-copy-price) and repricing.
Horizon uses the scheduled marker's next UTC
midnight; band, horizon and survival limits are the [glossary contracts](_GLOSSARY.md#ranking-copy-price).
Maker share counts the unfiltered window entries in scope markets; coverage is published rather
than gated. Pass two refuses any row outside the scope or a scope that does not cover its entries.
No print yields `no_print`; outside the band/horizon yields the corresponding disposition.
Before scoring output, one fee coverage census reports required, resolved, missing, conflicting
and unsupported conditions for the candidate and scope SHA-256. A refusal identifies the cycle,
condition, row second and reason. It stops the loop with the cycle retained. Preserve the scope
file, census and refusal lines and keep the installed cache and current batch serving. With the
loop flag at `run` and no deployment drain in progress, restart the unit once to resume the same
cycle and reacquire scope. If it refuses again, or refused during an install or rollback drain,
use the [unprepared-candidate recovery procedure](#recovery-and-damage-boundaries) and the fee
refusal boundary in [release step 3](#forge-release-deployment-and-rollback).
Pass two writes `hit_rate`, `maker_share`, per-position `oracle_outcomes.csv`, and the versioned
`oracle_manifest.json` (oracle 10, including `fee_rate_counts` and the consumed scope SHA-256) whose
canonical hash is `ranking_batches.config_hash`. **Stage 3** records
the exact publication request, atomically publishes it through the idempotent
`publish_ranking_batch_v2` RPC (classifier 6; historical requests belong to their prior release),
verifies that exact batch is `latest_ranking`, and writes the
accepted cycle record. The legacy lane captures a full watermark for its unchanged-day check;
the fresh lane writes its configuration without scanning the installed cache. Completed-cycle
retention deletes eligible old cycle cache files; there is no SQLite reclamation, index rebuild,
or checkpoint stage (#544).


**Oracle rollback:** reverting the ranker code alone does NOT restore the
prior ranking — `latest_ranking` always serves the maximum `batch_id`. To roll back
externally: restore the prior binary/checkout pair through the
[release procedure](#forge-release-deployment-and-rollback) at a boundary the release procedure
allows and reinstate the run intent. A prepared request retained at that boundary is replayed first,
unchanged and under its own oracle version; that publication is recovery, not the rollback. The
next zero-argument cycle publishes a strictly newer batch under the prior rules: each cycle's
manifest binds its own `as_of` and input hashes, so its
content-addressed publish key is new. (Any argument, `--notes` included, makes the wrapper a
non-production one-shot that skips schema-two candidate setup.) Then verify that this batch, whose
manifest carries the prior oracle version, has a strictly larger `batch_id`, is `latest_ranking`, and
that service membership converged.
#757 removes the prior oracle's writer/reader paths; its two installed
cache tables remain inert. The prior rules and exact code are preserved in
[Rules before #757](32-RANKER-DECISION-RECORD-AND-FORWARD-BENCH.md#rules-before-757).


> **Purge-free publication (#544).** `rank_and_push.sh` never invokes `purge` or
> `purge-infra`; `--skip-purge` remains only as a backward-compatible no-op. Both direct
> commands obey `PE_BOOTSTRAP_PURGE_ENABLED=false` as report-only. Keep that value false.
> Any future delete requires separate operator authorization and is not part of a ranking
> cycle. A pre-existing `meta.reclamation_pending` obligation is recovered only through the
> recovery-only `pe-bootstrap recover-reclamation` path after the evidence gate below; that
> command cannot select or delete wallets.

Production defaults are baked in (override via flags): `--universe-from-trades`,
[`ranker_half_life_days`, `ranker_window_days`, `ranker_ttr_hours`, `ranker_prod_min_trl`
and the scoring price/band/survival limits](_GLOSSARY.md#ranking-copy-price). Pass one keeps its
zeroed per-month gates and `--scheduled-only`; pass two has no per-month or coverage gate.
The publisher keeps every survivor, plus non-survivor bench rows as needed to reach its
requested minimum. Publication read-back pins the latest batch id and pages its immutable entries
in rank order. Read-back must match the exact published batch. The scheduled wrapper takes no
prior-ranking snapshot and writes no comparison. Use the explicit `--snapshot-current` and
`--before-ranking-json` flags only for unsealed or synthetic runs. For Polymarket
15-minute data from 2026-10-26 UTC onward, use real data only for operational facts.
Latency shift uses the canonical print window; deterministic first-entry order remains
`(timestamp_unix, source_trade_id)`.

> **Δ deploy ordering (#530).** The ranker's Δ=2 assumes the service copies at
> websocket speed. Deploying a Δ-lowering ranker change follows SERVICE-FIRST
> order: pe-service ships with `polymarket_activity_ws_enabled=true` and its
> stale-fallback budget verified (docs/35), and only then does the forge
> checkout pull the new `LATENCY_SHIFT_SECS`. Rollback is the reverse (docs/35
> "#530 websocket rollback ordering"). The +1-week re-check compares the
> measured leader→fill span artifact and reports late copies; the owner keeps Δ at 2s.

> **First full-universe run — stage the half-life.** For the first run after moving to
> the full trade universe, override with `--half-life-days 0` (decay off) so a
> surprising cohort shift is attributable to the wider universe rather than the decay;
> drop the override on subsequent runs (#370).

> **Schema-two collection is built in.** Use the private-candidate lane and its
> accepted generation/freshness proofs before publication. The historical Part 1 v1
> refresh and auditor are retired (#842).

### Overrides (research / re-push)

- `--universe <file>` — rank a curated wallet file instead of all-trade-wallets.
- `--half-life-days N` — override the production decay half-life.
- `--skip-discovery` / `--skip-backfill` — retain the recorded lane's skip semantics.
  Both skipped is a no-op before lane dispatch; legacy refresh otherwise refuses;
  `--skip-discovery` also skips `activate-next`, so it activates no new wallet.
- `--skip-rank` — reuse the ranking in `--out-dir` for a fresh re-push. Oracle 9 and later preparation
  requires that directory's retained `market_scope.json` to match the manifest's input SHA-256.
  Oracle 8 preparation uses the manifest's existing scope binding. A prepared request resumes
  from its saved bytes independently of the scope, manifest and ranked CSV.
- `--skip-purge` — backward-compatible no-op; automatic wallet deletion is retired.
- Pure re-push: `--skip-discovery --skip-backfill --skip-rank --out-dir <prior run>`.

### Forge lock and reclamation-evidence contract (#544)

The three production lock inodes are persistent and kernel-held:

1. `data/eval-results/.rank_and_push_loop.lock`;
2. `data/eval-results/.rank_and_push.lock`;
3. `data/wallet_cache.db.lock`.

Acquire them only in loop → one-shot run → cache order. Shell uses `flock`; Rust uses
`fs2` on the same inodes. Every owner opens without truncation, acquires exclusively and
nonblocking, then writes its decimal PID. Contention changes neither inode nor PID contents;
process exit releases ownership, including after a kill, without stale-file reclamation. Every
read-write `pe-bootstrap` entry acquires the cache lock before opening SQLite; true readers use
the read-only open path. Pre-#544 PID-file artifacts do not coordinate safely with this scheme:
before activation, stop and prove the absence of every legacy loop, one-shot, and bootstrap
process, then prohibit those artifacts from invocation.

Before cache activation, hold all three locks and capture the gate:

```bash
pe-bootstrap reclamation-evidence --db data/wallet_cache.db \
  > "$CACHE_ACTIVATION_RECLAMATION_EVIDENCE"
```

Inspect the newest `purge_status.jsonl` records, `meta.reclamation_pending`, freelist pages,
required trades-index inventory, and resolved `SQLITE_TMPDIR` path/device/free space. Activation
requires the marker absent, all required indexes present, and the path/device unchanged from the
preliminary capture. If and only if the marker is pending and the operator separately authorizes
recovery, run `pe-bootstrap recover-reclamation --db data/wallet_cache.db`, then capture and
inspect the evidence again. Missing index, changed path/device, insufficient space, or recovery
failure stops before checkpoint or rename.

### Version-two cache generation and fixed-path activation (#544)

The frozen-payload and marker-projection procedures in this section describe historical
**format 2**. Current cycles use the [format-3 candidate contract](#fresh-private-candidate-cycles-and-the-scheduled-schema-two-lane-588-648)
and its export-bound final-stage record. Cache schema two alone does not select the history format.

Build and resume the side cache by its hash-bound manifest and explicit `--db` path. Version one
is sealed into `*_v1_sealed` audit tables; version-two consumers read only complete normalized
activity and CLOB-payout generations, and no API unions the generations.

New `activity_groups_v2` tables retain the `source_trade_id` primary-key index for
deduplication and projection joins and `idx_activity_groups_v2_wallet_time` for
collection and ordered wallet reads; the unused condition index was removed from
schema creation. A 761-second sample from `/proc/<pid>/io` and staging receipts
while collection ran undisturbed on Forge measured 1,535 committed rows/s,
25,188 physical write bytes per roughly 1.1 KB logical row, 2,506 physical read
bytes/row and 38.7 MB/s writes, with a 222.6 GB candidate on a host with 15.9 GB
of memory. The model assumes one randomly placed index leaf per row: a WAL frame
carries a whole 4,096-byte page plus a 24-byte frame header and checkpoint writes
the page back, or about 8,216 bytes/row for the removed condition index, about a
third of the measured total. This saving is an estimate, not a measurement,
pending a before-and-after comparison of physical write bytes per committed row
on the same collection. The retained primary-key index still incurs its own write cost.

Existing condition indexes remain accepted and are never dropped automatically;
finalized cache bytes must remain unchanged because finalization with `--stage-record` hashes the physical file.
Backward reads remain compatible, but do not run an older `cache-migrate-v2`,
`cache-populate-activity-v2` or `cache-finalize-v2` against a finalized cache created
without the condition index: these commands recreate the index, rewrite the file
and invalidate the physical hash bound into its stage record and any prepared
publication. Keep the artifact unchanged and finish its bound publication with
the index-free binary. If an older writer is required, resolve any pending
publication through the recovery procedure below, then use a separate private
candidate and regenerate its stage record and publication request before activation.

```bash
pe-bootstrap cache-migrate-v2 \
  --db "$CACHE_V2_SIDE" --manifest "$CACHE_BUILD_MANIFEST"

pe-bootstrap cache-verify-frozen-v1 \
  --db "$CACHE_V2_SIDE" --frozen-payload "$FROZEN_PAYLOAD_REFERENCE"

pe-bootstrap cache-populate-activity-v2 \
  --db "$CACHE_V2_SIDE" --frozen-payload "$FROZEN_PAYLOAD_REFERENCE" \
  --fixed-end "$FIXED_END_UNIX" --generation 1

pe-bootstrap cache-populate-payout-v2 --db "$CACHE_V2_SIDE"

pe-bootstrap cache-finalize-v2 \
  --db "$CACHE_V2_SIDE" --stage-record "$CACHE_STAGE_RECORD"
```

Frozen verification precedes all activity I/O. Each completed wallet commits its aggregates and
receipt together; restart schedules only missing exact receipts. Collection completion validates the
complete receipt set and aggregate content and installs the bounded activity manifest in the same
transaction, retaining receipt rows (the storage marker is defined in `_GLOSSARY.md`). This requires
no payout or classification, so another activity generation can start immediately.
Completion, first finalization, activation and restore validate aggregates one wallet at a time with
unchanged aggregate/receipt digests; Rust and Parquet projection verification stream their ordered rows.
Finalization also verifies payout coverage, builds the Rust ledger/classifier
projection, and records its count and digest.
For frozen and fresh collections, resuming an unfinished collection (no activity manifest
installed yet) validates receipt identity, shape and count constraints without reading
aggregate content; invalid receipts fail before source I/O.
Because wallet writes are atomic, completed-wallet content corruption (such as a deleted
group with its receipt intact) is detected at collection completion instead of restart,
and full content validation remains mandatory at completion and first finalization.

Rank and cut over through the one publication path. It exports and verifies the schema-two
Parquet projection, computes the first-entry taker-print rerank, durably prepares the publication
request, activates the side cache and resumes that exact request. The export copies the certified activity rows with eight DuckDB cursors, one key range
each, merged into one file, and certifies the exported projection against the finalized count and
digest; it does not re-read SQLite's projection or assert that SQLite stays unchanged afterwards. An
export failure stops a schema-two cutover run. The fresh lane's first finalization certifies,
checkpoints and syncs without hashing the file or writing a stage record. It re-finalizes with
`--stage-record --ready-file` after export and the capture join, with pass one beside its
post-close hash and a join before pass two/request preparation, so the stage hash covers
the installed bytes and certified export; a pending request's replay relies on activation's
bound-artifact checks.
Refinalization reuses the projection only when the finalized database's saved activity generation,
reference, aggregate and manifest digests, payout generation/coverage and evidence digest, and
classifier version are unchanged, and the existing projection's recomputed count and digest match
the recorded values; missing or changed proof refuses reuse. Refinalization holds the write lock
without writing and recomputes that digest over the committed projection from eight read-only
connections, one key range each, hashed in key order, so the bytes are the serial read's while its
random activity reads overlap (#675). A different recorded classifier
version instead runs full activity verification and rebuilds the projection with the current
classifier. The current classifier version and its entry rules are `ranker_classifier_version`
in `_GLOSSARY.md`. An activation accepts an installed cache of classifier version one to three. Each rebuilding finalization loads a wallet once, validates its entire aggregate
vector, then classifies that same vector; a classifier stopping point never truncates validation.
Manifest installation and projection replacement commit together with a cleared, unfinalized state;
the finalized state commits in a second transaction, after the digest is computed over the committed
projection by the same eight readers, under a re-taken write lock that refuses if any other
connection committed in between. A failure before the first commit changes nothing; one after it
leaves only an unfinalized projection, which the next finalization rebuilds. Content
validation finishes before any deferred projection error is returned; a missing manifest and its
archived identity are installed only after validation and projection succeed, so a projection error
that automatically rolls back SQLite's transaction cannot leave either committed independently.
Reuse skips that activity-generation verification and reclassification. The payout evidence digest
streams every evidence row in market-ID order, binding `market_id`, `end_date_unix`, `payout_status`,
and `payout_vector_json`, including markets currently excluded from the projection. It covers the
entire payout table because the rebuild's eligibility query has no generation filter. Projection
digest recomputation walks the projection and looks up its activity rows by source-trade key;
the join order prevents SQLite from choosing a full activity traversal. It retains payout coverage
verification, checkpointing and sidecar checks; `--stage-record` additionally retains the full-file
hash and stage-record write. Receipt or activity
corruption outside the projected values introduced after first finalization is detected by
activation's full candidate manifest/content validation, before replacing the fixed cache:

```bash
PE_PYTHON="$PE_PYTHON" bash scripts/rank_and_push.sh \
  --db "$CACHE_V2_SIDE" --engine duck \
  --cache-stage-record "$CACHE_STAGE_RECORD" \
  --fixed-db "$FIXED_PHYSICAL" \
  --prior-cache-backup "$CACHE_PRIOR_BACKUP" \
  --skip-discovery --skip-backfill
```

`FIXED_PHYSICAL` is the regular file behind `data/wallet_cache.db` (`readlink -f`); activation and
restore refuse a symbolic link. The exact publication request carries the side path, fixed path,
rollback-backup path and finalized candidate hash inside its `publish_key`. New two-file cycles also
bind the SHA-256 of the immutable `wallet_cache.<cycle>.side.stage.json` staging evidence;
legacy requests keep their existing prior-bound tuple. If the process stops after preparation, the existing pending
pointer resumes idempotent activation before publication; no additional pointer is used. Before
either first activation or resumed activation, the publisher validates the complete request and
returns the sole activation tuple consumed by the wrapper. A content-hash mismatch therefore fails
before any cache mutation. Request and pointer replacement fsync both the new file and containing
directory. For a new cycle, activation checkpoints the installed main `F` and requires its hash to
match staging's recorded `H0`, including any writes previously committed only to WAL. Drift refuses
before any rename. It validates the candidate `C` against the prepared request, then renames
`F → D`, fsyncs the directory, renames `C → F`, and fsyncs again. Both destinations must be vacant;
there is no copy fallback. `D` holds the exact old bytes. A crash in the gap leaves `F` absent and
`D + C` present. The next activation or pending-publication resume validates `D` against `H0` and
`C` against the prepared candidate hash before completing `C → F`. Unknown combinations refuse
without moving or deleting files. Ordinary writable commands require an existing database.
Legacy pipeline forms and `--create-cache` provisioning are retired (#842); they refuse
before opening or creating a cache. First installation uses the seeded schema-two procedure.
`cache-stage-v2` still provisions verified candidate copies. Legacy activation/restoration retain
their explicit backup-copy behavior; those paths never initialize an empty installed cache.
Legacy cycles with an existing prior and no new staging evidence retain their existing activation
and restoration behavior, including the live cutover cycle. Never convert their evidence or request.

The wrapper remains the one-shot run-lock owner. For activation it passes the inherited run-lock
descriptor and, under the supervisor, the inherited loop-lock descriptor. `pe-bootstrap` verifies
each descriptor's inode, PID stamp, and live kernel contention before skipping only that lock; Rust
always acquires the cache lock. A direct `pe-bootstrap cache-activate` call without that verified
handoff continues to acquire loop → run → cache itself.

The wrapper also passes the cycle's final-stage record (`--final-stage-record`). The finalizer wrote
it after computing or verifying the candidate's projection digest over exactly the bytes it hashed, so
activation compares the candidate's stored projection summary with the record instead of recomputing
the digest; it refuses a record of another format, schema, path or hash. Candidate activity
content and receipts, payout coverage, projection count and classifier agreement still run.
For a schema-two outgoing cache, the wrapper passes the newest accepted candidate-lane request.
When that cycle's accepted activation installed exactly the outgoing fixed main at staging's H0,
activation skips its activity-manifest verification and the outgoing projection digest, checking
only the stored projection summary's form, count and classifier; the H0 hash still binds the bytes.
Otherwise both run in full, the digest recomputed from the same eight read-only readers while
activation holds its write lock without writing (#675). Without the final-stage record, activation also
recomputes the candidate's digest (#682).

Before the bound corrected batch becomes current, restore that exact prior cache by its recorded
hash and schema. For a new cycle set `CACHE_PRIOR_BACKUP` to its `.displaced.db` (`D`) and
`DISPLACED_CACHE_BACKUP` to its now-vacant `.side.db` (`C`). For a legacy cycle retain the original
prior and displaced arguments. A history-format-3 publication also needs its cycle's final-stage
record, `FINAL_STAGE_RECORD=<cycle out dir>/cache_stage_record.json` (written by the export-bound
re-finalize); restore refuses format 3 without it, including an interrupted restore, and does not
use it for a format-2 publication. Preserve the rejected cache for audit:

```bash
pe-bootstrap cache-restore-prior \
  --fixed-db "$FIXED_PHYSICAL" \
  --backup "$CACHE_PRIOR_BACKUP" \
  --displaced-backup "$DISPLACED_CACHE_BACKUP" \
  --prior-sha256 "$PRIOR_CACHE_SHA256" \
  --prior-schema "$PRIOR_CACHE_SCHEMA" \
  --publication-request "$PUBLISH_REQUEST_FILE" \
  --pending-pointer data/eval-results/rank_and_push.pending \
  --final-stage-record "$FINAL_STAGE_RECORD"
```

Run this only with `SUPABASE_URL` and `SUPABASE_SECRET_KEY` in the environment after stopping the
rank supervisor. Restore validates the pending pointer, the complete request `publish_key`, the
fixed/prior activation paths, and the installed corrected-cache hash while holding the Forge lock
stack. It then asks authoritative `ranking_batches.publish_key` whether that exact publication was
ever consumed. A consumed publication, a missing/malformed pointer or request, or unavailable
authority refuses restoration; recover by rolling forward through the existing pending-publication
path. There is no operator assertion flag. New-layout restore records the direction in
`wallet_cache.<cycle>.side.restore.json`, renames the rejected `F → C`, fsyncs the directory, then
renames `D → F` and fsyncs again. The same restore command completes an interrupted gap or confirms
an already completed restore; it copies no cache. Keep the request, pointer, staging evidence and
restore marker. The marker prevents a pending-publication resume from reinstalling the rejected
candidate. Stay paused until the recovery is resolved. Schema one retains `auto | duck | sqlite`; schema two
requires the verified DuckDB snapshot and refuses SQLite.

### Fresh private-candidate cycles and the scheduled schema-two lane (#588, #648)

Recurring schema-two publication builds each cycle in a **private candidate** copied from the
checkpointed fixed cache. Current cycles use [history format 3](_GLOSSARY.md#history-format-3-and-classifier-6-739):
collection identity 5, acquisition 4, classifier 7 and export manifest 3, without a cache `user_version` change.
Frozen identity 4 keeps acquisition 3 and classifier 6; follow the [identity-5 release boundary](#identity-5-release-boundary-822).
The union includes acquisition candidates, every retained history and the prior head's exclusions;
no frozen reference narrows it. Neither classifier 6 nor 7 finalizes a format-2 head.

```bash
# Under the cache lock: checkpoint, copy to pending while hashing the fixed main, then
# decide quick-check reuse from H0, atomically record evidence, verify and adopt the copy.
# --prior reserves the legacy name; no prior file is created for a new cycle.
# Schema-one input also gets its H0-bound build manifest for the initial seal.
# Every path names a file in an existing directory (the cycle directory beside the fixed
# cache): staging never creates directories.
pe-bootstrap cache-stage-v2 --db "$FIXED_PHYSICAL" --prior "$PRIOR" --side "$SIDE" \
  --manifest "$CACHE_BUILD_MANIFEST"
pe-bootstrap cache-migrate-v2 --db "$SIDE" --manifest "$CACHE_BUILD_MANIFEST"   # unsealed candidate only
# Skipped on a retried cycle whose candidate already records $BATCH in wallet_activation_batches
# (rank_cycle_manifest.py activation-batch; an unreadable probe exits 2) (#788):
pe-bootstrap winner-discovery --db "$SIDE" --defer-activation \
  --participant-audit "$RUN_DIR/participant_audit.$$.$(date -u +%Y%m%dT%H%M%S%NZ).json" \
  --recurrences "$RECURRENCES" --end-date-min "$FLOOR"
pe-bootstrap activate-next --db "$SIDE" --batch-id "$BATCH" --audit-csv "$AUDIT"
pe-bootstrap cache-populate-activity-v2 --db "$SIDE" --fresh-generation "$N"
pe-bootstrap cache-populate-payout-v2 --db "$SIDE"         # skip only when candidate-targets --after-collection returns 1 as field three
pe-bootstrap cache-finalize-v2 --db "$SIDE"                # certify, checkpoint and sync without a stage record
COVERED_SERIES="$(python3 scripts/rank_cycle_manifest.py participant-series --db "$SIDE")" || exit $?
pe-bootstrap market-scope --out "$RUN_DIR/market_scope.json" --end-date-min "$FLOOR" \
  --recurrences "$RECURRENCES" --series "$COVERED_SERIES"   # every ranking run (#784)
```

`--fresh-generation N` records the versioned acquisition identity specified in
[`_GLOSSARY.md`](_GLOSSARY.md#history-format-3-and-classifier-6-739).
The collector validates predecessor records and certificates and derives the wallet union before
sampling/freezing the settled end. New roots read full history; polled successors read
`(previous_end,new_end]` for wallets with usable predecessor history; identity-4/5 acquisition
failures resume from their receipt's continuation frontier instead. A partial resumes incrementally;
a no-progress read keeps its mode and start. New wallets, other previous exclusions and explicit
repairs read full history. Standalone generation numbers may have gaps; the frozen identity
binds the predecessor. Wrapper adoption requires the consecutive archived chain described below. Acquisition 3 keeps otherwise valid rows missing a condition id or
token for scoped classification/ignored-record accounting; acquisition 2 and public service readers
retain strict acceptance.

**Transition in admission.** The first format-3 admission performs the format-2 predecessor walk
once, verifies its receipts and creates certificates, tables and write-authorization triggers in
the same transaction as the new identity-5 admission. Complete wallets, including empty histories, are certified;
excluded wallets with an authenticated earlier complete receipt are certified with unknown recency;
proofless excluded wallets must have no rows and stay uncertified. Both excluded classes next read
in full. Retained rows without usable proof are fatal. Interruption before commit reruns the walk;
after commit, resume returns the frozen identity. Later admissions check certificates/receipts
without history visits. No separate transition command exists.

Since 2026-10-31 (#821), new admissions defer no wallet: complete predecessors
read incrementally every generation, and a historical `dormant_deferred` predecessor reads in
full. Roots, new wallets, other exclusions and explicit repairs still read full history;
proved partials continue from their receipt frontier. Identity 4 and its recorded quiet/repoll
fields remain unchanged for validation and frozen resume, including authentic historical deferred
receipts. No weekly full-read reconciliation remains. A venue revision behind an incremental
frontier requires explicit `--full-read-wallets` repair on a new generation; neither incremental
coverage nor a full re-read proves venue completeness (`15-SOURCES.md`).

The wrapper resolves the window, default decay anchor and market floor before discovery and
collection from the production cycle's UTC creation day; overrides and parameterized defaults
follow `ranker_window_days` in the glossary. Discovery and candidate checks use those bounds;
ranking lists its markets after refresh. A cycle crossing midnight keeps its creation day's
window. Reports state the actual activity, discovery, `as_of` and publication clocks: a long
cycle has no promised publication delay, and research retains its own recorded-`as_of` checks.
Participant discovery uses the ranking recurrences and floor, both trade roles, and persisted
interval coverage (`docs/27`). Schema-two ranking reads the explicit covered series set by id.
After a successful discovery that set holds no series excluded by gate F's slug rule
(`ranker_market_scope`, #871); a resumed pre-release candidate or an import can still list one,
and `market-scope` skips it before any read and records it. `participant-series` refuses absent,
malformed or null-set coverage. Schema-one ranking keeps
listing the catalog.

Admission preserves activity rows, receipts, manifests and cumulative drops, clears the derived
projection/binding and invalidates finalization. Incremental collection strictly inserts only fetched
rows and their fetched-set receipt in one wallet transaction; no carry or re-stamping occurs.
The receipt-chain verifier owns effective history. An unchanged automatic full read writes only its
receipt, without a history read/write or per-aggregate identity probe. A differing non-repair full
read with a history proof checks all stored history, keeps rows at the same source second and ID
with identical canonical aggregate bytes, deletes other stored rows and strictly inserts only
unkept fetched aggregates; a foreign-wallet identity is fatal. A non-repair full partial with a
history proof follows the same rule inside its fetched window and deletes the tail after its
acquired end; an incremental partial inserts its proved rows. Full reads without a history proof
retain delete-all replacement. Explicit repairs
always replace after logging stored/certified digests, keeping a proved partial or empty history
when no window was proved or proved windows failed aggregation. Other exclusions and deferrals keep retained rows and never reset the chain. Historical manifests are
commitments, not queryable snapshots. Keep staging evidence and `H0`; resumed staging leaves progress
intact and never recaptures a changed installed baseline. Activation preserves old fixed bytes at `D`.

A retry retains bounds/lists and skips valid receipts. Startup and collection completion authenticate
receipt membership, acquisition and sealed commitments without reading history; finalize performs
the verified pass over every available wallet. A completed generation returns the same manifest
without source calls or a new clock. Authentic older identities resume without rewriting their bytes.
Format-3 consumers use receipt availability and head certificates, never generation-equality probes
of activity rows or the `activity_type` mirror.

A wallet whose acquisition cannot be parsed, identified, bounded or bucketed, or has an incremental
same-wallet identity collision, is excluded with its reason/evidence retained. Identity 4 probes one
unsplit window, then walks forward with the verified [ascending boundary lookup](15-SOURCES.md#forge-forward-activity-window-lookup-747).
Continuing acquisitions and full reads certified with at least 5,500 source rows skip the probe.
The lookup places bounds only; descending terminal pages prove every kept window. A saturated
one-second window remains fatal, and a looked-up window that is still full stops without keeping it.
Identity 5 reads `/v2/activity` in ASC cursor chains with the same bounded-window capacity:
an over-cap attempt is discarded before an exact retry, and only terminal chains are kept.
Every nonterminal page must contain a row; repeated cursors, empty continuations and malformed
envelopes exclude the wallet and hold publication, including when earlier windows proved progress.
Acquisition 4 authenticates both the frozen v1 offset form and the v2 cursor form, never mixed
within a receipt. Window sizing, proof rules and in-flight memory are canonical in the
[identity-5 contract](_GLOSSARY.md#identity-5-acquisition-4-and-classifier-7-822). Missing condition/token
alone follows acquisition 3/4's relaxed mapping acceptance above. Acquisition 4 additionally
retains non-executable anomaly evidence under the [#822 contract](_GLOSSARY.md#identity-5-acquisition-4-and-classifier-7-822). Every non-deferral failed acquisition without a
partial verifies retained history in the exclusion transaction, in either read mode, except an
explicit repair's replacement. Partial history parts are verified at finalize when the wallet
completes. A partial atomically commits proved rows and an excluded `acquisition_failure` receipt
with complete aggregation and an acquired end strictly between its start and the generation end;
zero-row partials are valid history parts. Excluded receipts keep zero outer counts, the empty digest,
SQL `fixed_end_unix` equal to the frozen end and no current certificate/projection/spool rows.
With `bootstrap_polymarket_wallet_timeout_secs` set, identity 4/5 checks one non-resetting deadline
before outer retries and further walk windows, never cancels an ordinary page fetch in flight, and keeps proved
windows on expiry. A walk always attempts its first window. The shared held-row bound comes from
[`ACTIVITY_WALK_HELD_ROWS`](_GLOSSARY.md#polymarket-public-source-pollingconfig).
Same-generation resume skips the committed receipt; the next generation continues acquisition
failures in their own mode from the receipt frontier. Aggregation failures and collisions read full. Equal-revision incremental collisions also exclude. Missing
proof, foreign-wallet collisions or unreceipted current rows fail the cache closed.

Incremental reads do not discover revisions wholly before the lower bound. Select repair wallets
**before starting a new generation**:

```bash
pe-bootstrap cache-populate-activity-v2 --db "$SIDE" --fresh-generation "$N" \
  --full-read-wallets "$WALLET_A,$WALLET_B"
```

Selection is the frozen `repair_wallets` subset in identity 4/5; it cannot change on resume.
Repairs reconcile revisions/deletions and logical history damage, preserve cumulative drops, and
cannot repair structural SQLite damage or damaged certificates/receipts/manifests/state. Follow
[the damage boundary](#recovery-and-damage-boundaries) before selecting a repair. The shared paced
fetcher, bounded reads/channel and single writer remain. Under a budget, a window whose page
exhausts its internal retries retries in place while the deadline allows, retaining earlier proved
windows. A recoverable identity-4/5 probe failure advances to the walk regardless of budget;
without a budget, transient exhaustion in a walk window or legacy read exits
`rank_and_push_tempfail_exit`. Permanent errors stop the cycle.

**Verified pass, spool and export.** Finalize visits every available wallet once (complete,
non-excluded head receipt, even with zero fetched rows), verifies its effective history while
classifying it with the recorded classifier (7 uses `classify_scoped_historical_second_with_anomalies`;
frozen 6 uses `classify_scoped_historical_second`) in whole-second chunks of at most
`projection_chunk_aggregates` (#747), and writes its new certificate and cumulative drops after the
wallet's last chunk; a failed check or scan commits no certificate or spool.
It reports ignored activity by type, drops by cause and neg-risk markets missing a group id.
`ranker_entries_v2` stays empty. The [projection spool contract](_GLOSSARY.md#history-format-3-and-classifier-6-739)
binds `<candidate>.projection-v3.jsonl` in `ranker_projection_inputs_json` with `oracle_version`,
`projection_spool` and `certificate_digest`. The payout binding includes `neg_risk_market_id` and
requires coverage `group_version=1`; older staged payout pages restart from page one.

The streamed spool is synced/renamed beside the candidate before finalize commits. A rebuild deletes
its uncommitted/temporary spool first; committed reuse leaves it intact. Readers verify its size
and SHA-256 before reading. Missing/altered committed spools fail closed and require guarded
pre-prepare abandonment/restaging. Export converts it to compact Parquet, keeps payout evidence,
recomputes projection count/digest from Parquet and writes manifest 3 last. A retry after export or
an interrupted pass two reruns export from the retained spool. Retirement deletes it;
retained requests keep it. Format 3 has no marker inserts, join digests or copied activity export.

Before pass two, the wrapper re-finalizes with the actual cycle export manifest, including a
non-default Parquet directory:

```bash
pe-bootstrap cache-finalize-v2 --db "$SIDE" --stage-record "$CACHE_STAGE_RECORD" \
  --export-manifest "$EXPORT_MANIFEST"
```

Re-finalize validates input bindings and the state's count/digest/classifier/oracle against that
manifest, re-checks certificates, spool and the cycle's sealed manifests/receipts inside its
verification transaction, then checkpoints/hashes the candidate. It never regenerates predecessors
from advanced certificates or re-reads history/projection. The final-stage record binds the export
manifest's SHA-256 and summary. Until finalize, phase checks use identity 4/5's incoming
`certified_digest`; afterwards they use the finalized `certificate_digest`, once per stable proof
while data-version checks show no outside write. Publication reads freshness, stamps and scopes
only from certificates at this finalized head.

**Structural checks (#643 step 2).** Each uninterrupted recurring cycle runs at most two
`PRAGMA quick_check` scans (previously eight): the checkpointed fixed main under the
staging lock, then the finalized candidate immediately before activation. Initial
schema-one cutover runs three (previously ten), adding the first-migration input check
because standalone backups have no structural-check provenance; schema-two migration
resume and both finalizations run none. Missing-side activation recovery runs one per
attempt (previously two) on the matching-hash installed main, because a missing side
file does not prove activation already checked it; restore runs one (previously three)
on the immutable prior after hash/schema validation and before any displacement.
Staging skips its scan when the newest accepted candidate-lane cycle's own request
(`rank_cycle_manifest.py installed-request`, the cycle retention selects) installed exactly
the checkpointed fixed main: its `cache_activation` names this fixed path, a candidate
named `wallet_cache.<that cycle>.side.db` that has since been moved, and an expected hash
equal to the fixed main's, and `accepted_cycle_manifest.json` (written only after verified
publication, which follows a successful activation) sits beside it. That activation scanned
those bytes before installing them, so a cycle whose fixed main is its predecessor's
untouched candidate runs one scan, at activation, instead of two; any other fixed main is
scanned at staging as before. At 590 GB the measured plain-check baseline took about
10 h (17 MB/s of 4 KB reads on Forge, 2026-09-23). The activation candidate now starts
the walk-order prefetch described in [#694](https://github.com/sppburke/prediction-markets/issues/694).

Finalization certifies activity, payout and projection evidence, and with `--stage-record`
binds exact bytes, not every SQLite page. Damage outside those reads may now survive migration resume, the
post-seal step and either finalization, wasting private collection/ranking work before
activation refuses installation; fault localization is consequently later. Outgoing
and retained backups keep hash and schema validation. Format-2 outgoing validation retains its
accepted-H0 shortcut and otherwise runs in full. Format-3 outgoing validation uses H0 and the state's
recorded form: admission already checked records at those exact bytes; it never walks history,
recomputes a retired projection or needs a retired backup. New-layout activation and restoration move existing files;
legacy fallback/audit copies remain hash-verified. Backups may contain preexisting damage:
the prior's restore-time check decides whether it is eligible for restoration, and
post-rename hash equality carries that proof without another scan. All checkpoints,
sidecar rejection, candidate receipt/content digests, locks and publication gates remain in place;
hash equality proves byte identity, not health. `quick_check` itself does not check
UNIQUE constraints or index-to-table agreement; no routine full `integrity_check` is added.

Format-3 activation checks candidate hash equality with the export-bound final-stage record,
`quick_check`, the state's export summary and payout coverage, then outgoing H0. It carries
re-finalize's record checks to the installed bytes without a history re-read. Logical history damage
after a wallet's check is caught at its next available-cycle check. As of 2026-10-31 (#821),
new admissions no longer postpone quiet wallets to a weekly due read; frozen historical deferrals
remain unavailable until a successor reads them in full. The record-only activation check and the
time until a wallet's next available check remain integrity gaps, not proof that unchecked history
stayed intact. Rankings and publication inputs use only this cycle's checked rows. Incremental
checks verify retained history; they do not discover older venue revisions, which require explicit
full-read repair. This release adds no automatic reconciliation.

With `RUST_LOG=info` (or `pe_bootstrap::cache_migration=info`) in the loop environment,
each completed check emits one JSON event to stderr, inherited by the loop journal
(`journalctl --user -u pe-rank-loop`), with `role`, `path`, `file_size_bytes`, integer
`elapsed_ms` and `success`. The `activation_candidate`, `activation_missing_side` and
`staging_fixed` events also carry `prefetch` (`done`, `cancelled`, or `unavailable`); an
unavailable event includes the advice error. Their duration includes prefetch setup, the pragma,
and the worker join. Other roles measure only the pragma. A check returning an error still emits
an event with `success = false`; only a killed process emits none. Duration excludes
copying, hashing, collection and ranking. Staging stdout remains the single report in
`$OUT_DIR/cache_stage.json`; `$OUT_DIR/cache_build_manifest.json` and
`$OUT_DIR/cache_stage_record.json` keep their existing hash-bound contracts.
[#694](https://github.com/sppburke/prediction-markets/issues/694) records the measured check
durations; none establishes a total freshness bound. `cache-finalize-v2` logs one
`cache finalize phase completed` event per phase it runs, with `phase` and integer `elapsed_ms`:
`open_checks`, `history_preflight` and `input_binding`; then `verified_pass`, `spool_sync` and
`certificate_digest` when it builds the projection, or `spool_verification` when it reuses the
committed one; `export_verification` when bound to an export; `commit_checkpoint_sync`; and
`cache_hash` and `stage_record` when it writes a stage record.

Each full history-proof walk (head to root, in activity admission or collection, a
finalize, measurement or manifest verification) emits one INFO `activity history proof
loaded` event with `caller` (`activity_admission`, `activity_collection`, `finalize`,
`measurement`, `manifest_verification` or `other`), `head_generation`, `generations`
(receipt sets verified), `receipts` and integer `elapsed_ms`. It also reports
`read_ahead` (`done`, `cancelled` or `unavailable`), `read_ahead_error` only when
unavailable, and `read_ahead_budget_bytes` when runtime page-size discovery succeeds.
The budget covers configured reader caches, chunk buffers and conservative retained
SQLite overflow cursor indexes; connection, statement, thread and identity-hint
overhead are additional. Private read-only connections warm committed receipt pages;
returned helper failures disable advice without changing verification. Every helper
is joined before return, including on verifier failure. A legacy transition's
record-chain checks stop at already verified generations and keep their own `activity
record chain verified` event. Activity collection emits one INFO
`activity history proof reused` decision with `reused`. Admission's history walk
can be reused on the same connection for a resume or immediate successor when
schema eligibility and `data_version` prove equivalence. When `reused = false`,
`reason` is `no_carry`, `eligibility_unavailable`, `unexpected_trigger`,
`referential_action`, `data_version_changed` or `generation_relation`, and collection
falls back to the full walk. All other collection-time proof checks still run;
finalizers and callers without a carry retain their own full walks.

Install and roll back through the [release procedure](#forge-release-deployment-and-rollback).
Resume the same cycle with its fixed/prior/candidate paths, committed WAL, identities, receipts,
configuration and prepared request intact. A release that preserves parser/classifier versions
may install with a cycle retained at a stopped-attempt boundary. A classifier-version change
requires a clean publication boundary with `paused_complete`, no cycle pointer,
`cache_stage_record.json`, `ranking_publish_request.json` or pending pointer: a resumed cycle freezes
its pipeline versions. For classifier 6, follow the [first format-3 boundary](#forge-release-deployment-and-rollback)
and [catch-up handoff](#classifier-6-catch-up-and-coordinated-release-739); a retained format-3 request
transfers from the tested branch tree to its runtime-identical main release unchanged.

The zero-argument `rank_and_push.sh` production cycle enters this lane automatically when
the installed cache is schema two, and for the one-time initial cutover when `.env` sets
`PE_RANK_SCHEMA_TWO_CUTOVER` (`_GLOSSARY.md`). The lane is frozen in the cycle's
`cycle_configuration.json` (`cache_lane`), so a resumed cycle keeps its lane even if the
opt-in changes. A retained legacy refresh refuses (#842); its pending publication recovery
still publishes the exact request. In the fresh lane, Step 0 is the sequence above (legacy
`backfill`, `events` and `resolutions` read
retired `trades`/`source_cursor` and do not run), followed by the existing cutover path:
candidate capture into `candidate_cycle_manifest.json` alongside Parquet export, capture join,
then export-bound second finalization with `--stage-record`, `--export-manifest` and `--ready-file`.
Pass one starts at readiness beside the finalization hash; both join before pass two. This binds
the installed bytes and manifest-3 export summary. Pass two binds that
capture. The transient marker protocol is authoritative here: each attempt chooses
`stage2_ready.<wrapper-pid>.<UTC-nanosecond-stamp>.json` under its run directory. The binary
refuses an occupied marker (including a dangling symlink) or any path/inode alias among the
cache, sidecars, mutation lock, projection spool, record, marker, their atomic-write temp files
and optional export manifest, before locking or opening the cache. `--ready-file` requires
`cache-finalize-v2 --stage-record`. After commit, checkpoint, close, sidecar checks and sync,
the binary canonicalizes the cache, atomically writes `{ "version": 1, "pid": <child-pid>,
"cache_path": <canonical-cache>, "stage_record": <path-as-given> }`, then hashes the cache
and atomically writes the unchanged stage record while retaining the mutation lock.

The wrapper probes the regular, non-symlink marker's version, PID, canonical cache path and
record path before checking child liveness through `jobs -rp`, polling once per second. If the
child is gone it checks the marker once more before pass one. It logs
`[stage-2] running: <command>`, exactly one `[stage-2] ready pid=<pid> marker=<path>` before
pass one when readiness is observed, and `[stage-2] exited <status>` after the authoritative
`wait` and final marker validation. A child gone without readiness logs
`[stage-2] exited before readiness`. Invalid markers fail the protocol; exit zero without a
valid owned marker is status 1, including an old binary that ignores the flag. Pass one always
runs, even if capture or Stage 2 failed. Its mapped failure wins, followed by capture, then
Stage 2; pass two runs only if all succeeded. A failed pass one TERMs Stage 2 if still listed
as running, then reaps it. The EXIT trap also TERMs and reaps owned running children.
Cleanup removes only a still-valid owned marker; foreign, malformed, pre-existing and symlink
paths remain. A cleanup warning never changes saved statuses.

Stage 2 can install a record before pass one finishes. After interruption an old or newly
renamed record, atomic-write temp, or abandoned marker may remain. Resume repeats normal
finalization and both passes with a new attempt marker; a record alone never selects recovery.
Publication recovery remains bound to the pending request. No cache phase event, record format,
whole-cache hash, quick_check or gate changes. Release the binary and wrapper together; mixed
versions are unsupported. Roll back the paired release at a cycle boundary.

Scheduling moves pass one later (after the pre-hash phases), pass two earlier and request
preparation earlier. Existing export-age, cache-freshness and activity-window gates read those
earlier/later clocks with unchanged rules; forced DuckDB keeps its export-age bypass. Wallets
near the activity-window boundary can therefore have different admission outcomes. Each install
report states this timing effect. Byte identity requires identical complete inputs and clocks.
The expected 13–15 minute saving is a rollout hypothesis, measured from these log lines,
finalization phase lines and pass-one timestamps in the first installed cycle.

An initial schema-one cutover keeps its full initial `cycle_manifest.json` capture and
same-day gate; recurring cycles started on installed schema two write a two-field lane record
(`version`, `configuration`) instead. The new-cycle `pipeline-versions` output remains available
to candidate capture and the publisher. Then come
`--prepare-only`, `cache-activate` and the exact `--resume-request`. The candidate snapshot stamps
the UTC day when capture starts. The immutable staging baseline fixes the initial activity generation
and payout target for new cycles; existing legacy cycles read those values from their prior. The activity owner resumes the candidate's recorded head, including a manually started or
interrupted successor belonging to this cycle. `candidate-targets --include-bulk-root` appends
bulk eligibility as field four and `activity_complete` as field five; the default interface stays
three fields. Inside its read transaction, completion requires schema two, the selected generation
matching the validated head, and a completed manifest referencing that head's digest. Only that
completed selected format-3 head skips the collection invocation. Every format-2 head takes the
ordinary successor path (`initial + 1`) before finalization, even when fresh; this runs the transition.
Incomplete and unsealed bulk roots still collect under their frozen acquisition contract;
standalone collection authenticates receipts, with content checks retained for format 2. The wrapper always calls
`--after-collection`, including after a skip. The selected head's archived predecessor identities
must link back to this cycle's initial head and immutable staging baseline; Rust authenticates
receipts and links on collection. There is no fixed completion-successor count. Before collection
where inputs exist, and always after collection before payout or request creation,
`candidate-targets` applies these ordered obligations (#821):

1. Hold on every participant-tagged wallet outside `active_tradeable_wallets` or carrying a
   tombstone, naming each wallet's inactive/tombstoned reason, except an ever-infra wallet (an infra
   tombstone or flag, or a line of `deploy/forge/ever-infra-wallets.txt`): it is named as
   `[infra-excluded]` and never held (#826). The four exchange contracts stay blocked. Participants skipped for kept `infra` tombstones receive no new participant row
   and are reported separately, not silently admitted.
2. Hold unless persisted participant coverage matches the cycle's recurrences, names an explicit
   series set, has a market floor at or before the cycle's, starts at or before its window start and reaches the
   exclusive end `win_end + FILL_WINDOW_SECS`. A recorded activation batch never waives this:
   print wallets can first appear after the entry window ends.
3. Classify each head exclusion once from its recorded receipt. First, any exclusion of an
   ever-infra wallet is named as `[infra-excluded]`, with no hold and no successor (#826). Next,
   unrepresentable price,
   condition/outcome mapping and decimal tokens rejected by the exact-decimal parser are the
   owner's parser exception for acquisition 3 or earlier: name the wallet and reason every cycle, but neither hold nor take a
   successor for it, even when it has proved windows. Other parse failures (including a response
   that is not a JSON array) hold. Under acquisition 4's v2 cursor contract, a valid row of
   another wallet is retained as foreign evidence, not attributed to the requested wallet and not
   itself a hold, even when a completed window holds only such rows (an account's merged history,
   #926). Strict-binding reads retry a wallet mismatch under
   [`activity_wallet_mismatch_max_attempts`](_GLOSSARY.md#polymarket-public-source-pollingconfig) before the wallet is excluded. Then proved partials and historical `DormantDeferred` receipts
   require a successor; no-progress failures, aggregation failures and collisions hold. Name every
   held wallet and reason.
4. Take linked successors while a proved partial or historical deferral remains, an active
   tradeable wallet other than an ever-infra one is absent from the head's frozen wallet list, or the head's inclusive fixed
   end precedes `win_end − 1 + FILL_WINDOW_SECS`. This covers participants admitted after the head
   froze and the final print second. Each successor resumes or completes under its recorded proof.
5. After those obligations clear, apply the unchanged maximum-age policy. Only the initial head
   can take a reserve-only successor under
   [`candidate_top_up_reserve_hours`](_GLOSSARY.md#live-wallet-source-supabase-ranking-handoff-issue-339).
   A later head within the maximum age proceeds even inside the reserve; one above it holds.
   Actual trade/payout source times still govern preparation after downstream work.

Holds exit non-75 before payout and request creation; rerunning a held head does not
clear it. Repair participant/coverage holds on the retained side cache as below. After repairing
another cause, explicitly admit `cache-populate-activity-v2 --db <side> --fresh-generation <head+1>`;
the wrapper adopts that authenticated chain. Preserve all frozen configuration and evidence.
Format-3 re-finalize rejects record damage before preparation; activation binds those checks to
installed bytes without another history read. Format 2 retains its content checks.
The payout target is the staging baseline's active walk if present, otherwise its newest completed walk plus one;
a walk on the candidate is reused only when the newest completed walk's `completed_at_unix` is at or
after the selected activity head's fixed end. Otherwise the wrapper invokes `cache-populate-payout-v2`,
which resumes an active walk or starts `MAX(completed generation)+1`. Completion records the installing
invocation's start, so preparation never meets a payout older than its trades.
After every successful fresh-lane publication — the
ordinary path, automatic pending resume or explicit `--resume-pending` — the accepted two-field
lane record is written before the pointers clear. Recurring schema-two cycles therefore start
again on the same UTC day; the legacy lane retains the full accepted capture and unchanged-day gate.

**Physical layout.** The candidate lane uses the regular physical fixed file
(`readlink -f data/wallet_cache.db`) and derives per-cycle names beside it from the
durable cycle directory: `wallet_cache.<cron-UTC>.side.db` (`C`) and `.displaced.db` (`D`).
The `.prior.db` (`P`) name remains for legacy cycles. Rust writes the sibling `.side.stage.json`
staging evidence atomically before adopting the verified pending copy; `cache_stage.json` in the run directory is command output. The Rust lock owners derive the
cache lock and the loop/run lock directory from that physical path, so the physical
directory must carry two aliases to the repository inodes, checked before any mutation:

| Alias | Target |
|---|---|
| `<physical dir>/eval-results` | `<repo>/data/eval-results` |
| `<physical dir>/wallet_cache.db.lock` | `<repo>/data/wallet_cache.db.lock` |

Fixed, candidate, and retained backup must be independent regular files on one filesystem.
The cycle's own evidence selects the layout: new immutable staging evidence means direct-copy
staging and rename preservation; an existing prior without that evidence means legacy behavior.
An existing candidate with neither evidence nor prior refuses. Installed drift after staging is
reported against recorded `H0`; that hash detects drift but cannot reconstruct the original bytes.

After verified publication and both pointer clearings, retention deletes the completed cycle's
`D` (or legacy `P` and `D`), its projection spool and eligible older cycle artifacts. The existing durable
`accepted_cycle_manifest.json`, written after publication verification as a full legacy capture or
fresh-lane lane record, and `ranking_publish_request.json`
remain the discoverable cleanup obligation, together with the request-bound `.side.stage.json` for
new-layout cycles. Before admitting another cycle or taking the legacy unchanged-watermark exit, the wrapper
finds the newest accepted candidate cycle and validates its request and staging binding, then resumes
retirement. Pointerless `--resume-pending` also completes this cleanup without activating or publishing
again. The evidence stays as audit history; no new receipt format is introduced. Every completed
retirement pass synchronizes the physical cache directory, even if an interrupted pass already unlinked
the last backup. It accepts only regular files named
`wallet_cache.cron-<YYYYMMDDTHHMMSSZ>.{prior,side,displaced}.db` and their `-wal`/`-shm` sidecars,
and the candidate's `.projection-v3.jsonl` spool, from that cycle or earlier, in the request's
physical cache directory. A retained request keeps its spool. Pending pointer, cycle pointer
or `.forge_pause.json` presence, including malformed/symlink records, prevents deletion. A pause
defers cleanup and new-cycle admission; removing it lets the next loop pass finish retirement.
The installed file, its inode aliases, symlinks, directories, `..` paths and other names remain
protected. Staging still refuses another candidate allocation while an exact-cycle prior/displaced
backup remains; never delete a backup to bypass an unresolved publication.

At **830 GB per cache**, two full caches use **about 1.66 TB**, leaving **about 240 GB on a 1.9 TB**
device. Staging, activation, rename-gap recovery and rollback retain at most those two full mains.
Keeping the previous backup into the next copy would require 2.49 TB and is refused. The 240 GB
remainder is shared by WAL, exports, sort scratch, growth, filesystem overhead and other usage;
this arithmetic does not measure their peak usage. Format-3 capacity also includes the spool;
recompute headroom and retention horizon from catch-up measurements before ordinary operation.

**Historical schema-one cutover and acceptance.** For classifier 6, use the
[one-time catch-up](#classifier-6-catch-up-and-coordinated-release-739), including its temporary
freshness policy. The following remains the initial schema-one procedure. Complete any outstanding schema-one cycle and its
publication first. Create the two aliases, retire eligible previous backups, and check free space
for one candidate plus the measured WAL/export/scratch budget on that filesystem, then set `PE_RANK_SCHEMA_TWO_CUTOVER=prepare` and run
one zero-argument cycle, either under the supervisor or by hand while it is paused with
`scripts/deploy/forge_pause.sh`. It stages, seals, collects the full union, walks payout,
finalizes, ranks and prepares the exact request; the publisher's unchanged freshness checks
decide acceptance. On acceptance the wrapper prints `RANK_AND_PUSH_PREPARED_ONLY=<request>`
and exits 2 with the pending pointer retained and the installed cache untouched; under the
supervisor that non-75 exit stops the loop deliberately. While the value stays `prepare`,
neither recovery entry (automatic zero-argument or `--resume-pending`) activates: both print
the same line and exit 2 with the pointer retained. Record the measurement from the cycle
artifacts: the wallet union (`wallet_count` in the activity manifest of the candidate's
`activity_coverage_manifests_v2`, also in `candidate_cycle_manifest.json`), the candidate
size, elapsed time from the cycle log, and the source times the publisher accepted. Then set
the value to `1` and resume with the recorded run intent through the
[release procedure](#forge-release-deployment-and-rollback): the
pending-publication recovery activates and publishes exactly that request. If the publisher
refuses (stale source times, incomplete coverage), the cycle stops with the installed cache
untouched and the candidate, staging evidence, any legacy prior and log preserved; do not relabel times, narrow
membership or relax freshness. Require the next real scheduled refresh and publication
(installed schema two selects the lane automatically) before closing the schema-two
handoff.

#### Recovery and damage boundaries

Before a prepared request exists, abandon a cycle only after
`scripts/deploy/forge_pause.sh pause` (with `PE_FORGE_CHECKOUT` naming that loop's checkout, as for
every `status` and `restore` of this procedure) reports the loop inactive with no cycle descendant and
no held lock; then confirm `rank_and_push.pending` is absent and the cycle directory holds no
`ranking_publish_request.json`, remove `rank_and_push.cycle`, and delete only that cycle's
candidate, its projection spool (including uncommitted/temporary spool) and staging metadata.
Preserve the failure evidence before deletion. Preserve any legacy prior until its own recovery is resolved;
an outstanding prior will block the next new-layout copy. Once a
request is prepared, never delete it or start another cycle: the pending pointer resumes
activation and publication. If the pointer is missing but this cycle has a durable
`ranking_publish_request.json`, both recovery entries validate that request and reconstruct its pointer
through the publisher before discovery or collection. Both remain held while cutover is `prepare`.
After activation but before the publication is consumed,
`cache-restore-prior` with backup `D`, rejected destination `C` and `--final-stage-record` restores
the old bytes by rename for a new cycle, including its interrupted gap. For format 3 the record must
match the candidate path/hash; both interrupted-restore branches use its export summary, not a marker
projection. Missing or mismatched evidence fails closed. A legacy cycle keeps its prior/displaced arguments
and existing semantics. The supervisor must stay paused until the recovery is resolved. After consumption, roll
forward. Confirm the host paths before cutover and keep the prior until publication is confirmed.

**Logical history damage.** A structurally readable database can be repaired for named wallets.
A failed history check reports expected/observed digests and stops the cycle. Pause, preserve evidence,
abandon the failed unprepared candidate under the guards above, stage from the installed cache and
admit a new generation with `--full-read-wallets` for the named wallets. Repair logs stored/certified
digests and replaces history, retaining proved partial windows or nothing if no window was proved
or proved windows failed aggregation, so repeated failed downloads do not
keep a damaged wallet blocking later cycles. The pass verifies replacement before preparation;
cumulative drops survive. This applies to history damage at rest in an otherwise readable installed
format-3 cache; outgoing validation needs neither history nor a retired backup.

**Record damage.** Certificates, receipts, manifests and migration state cannot be re-downloaded.
Re-finalize checks them before candidate hashing; damage there refuses preparation and is recovered
by abandonment/restaging from the untouched installed cache. Certificate digest failure names the
table, not wallets. Damage to those records at rest in the installed file stops admission and is
detected, not repaired: restaging and `--full-read-wallets` cannot fix it. After publication,
`cache-restore-prior` refuses and retention has deleted the displaced backup. Keep the loop paused,
preserve evidence and obtain an independently verified restore or separately authorized reseed.

**Structural damage.** `--full-read-wallets` never repairs SQLite structure. Abandon a structurally
damaged candidate and restage from an intact installed cache. A structurally damaged installed file
loses its accepted-hash shortcut when bytes change and staging's `quick_check` refuses it. Preserve
the file/evidence while paused for an independently verified restore or separately authorized reseed.
Neither manual SQL nor a new candidate bypasses this boundary. Missing/altered committed spools use
pre-prepare abandonment/restaging, never regeneration.

From the first format-3 preparation onward, keep a format-3-capable release and fix forward through
the exact request. Never downgrade the cache in place; see [release rollback](#forge-release-deployment-and-rollback).

### Identity-5 release boundary (#822)

Install this Forge release only after pe-service phase 1b is installed. Apply the additive Supabase
`ranking_scope_drops_cause_check` migration allowing `unrepresentable` and read it back before the
first classifier-7 publication. Use the ordinary stopped release procedure at a clean publication
boundary; retained requests keep their recorded contracts. This procedure does not authorize a
production mutation.

New admissions freeze identity 5 / acquisition 4 / classifier 7, as defined in the
[anomaly contract](_GLOSSARY.md#identity-5-acquisition-4-and-classifier-7-822). An unfinished identity-4
root or generation resumes and seals under acquisition 3 before its identity-5 successor is admitted.
Interrupted identity-5 generations resume directly under acquisition 4. Format 3, projection oracle 6
and export manifest 3 remain unchanged. Recorded classifier-6 caches verify under classifier 6 during
activation, outgoing-cache checks, restore and recovery.

The first identity-5 cycle re-reads previously excluded wallets through normal wallet selection.
Its finalization report lists anomaly drops in `drops_by_cause.unrepresentable` and unresolved rows
in `unresolved_anomalies` (wallet, source second, kind, field, condition, asset and raw row hash).
Unresolved anomalies remain in effective receipt history and are classified again when later cycles
bind market evidence. Inspect these reports and the scope rows before publication. Remaining parse
failures, including non-array responses, still hold. The #821 reported parser exception applies only
to acquisition 3 or earlier.

Rollback to the previous release is available before the first identity-5 admission, subject to all
ordinary release prerequisites. After that admission, retain identities, receipts, certificates and
requests and fix forward; never downgrade or reinterpret the recorded cache in place.

### Classifier-6 catch-up and coordinated release (#739)

Rollout step 1 is the reviewed/tested combined release: current main reconciled, full gate and CI
green, cross-built Forge binaries and their dependency closure recorded with the tested git tree
and binary hashes, kept beside the installed release. One Forge operator owns the resumable record.
This docs procedure does not authorize Forge or Supabase mutation; the consent points below belong
to the owner. Record each completed step and resume it, rather than starting another cycle.

2. **Boundary.** Require flag `stop`, unit inactive, no cycle and no pending/unconsumed request.
   Resolve pre-release requests with their prior release and record installed/target identities.
3. Install the tested branch release through [release steps 1–7](#forge-release-deployment-and-rollback).
   Restoring the pause record must keep the recorded stop/inactive intent.
4. Record original `.env` values, then set this catch-up configuration before its cycle starts:

   | `.env` key | Catch-up value |
   |---|---|
   | `MAX_CACHE_STALENESS_HOURS` | [Owner's interim freshness bound](_GLOSSARY.md#catch-up-freshness) |
   | `PE_RANK_SCHEMA_TWO_CUTOVER` | `prepare` |
   | `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS` | `0` |

   Keep existing `PE_BOOTSTRAP_CLOB_CONCURRENCY`; pass-two pricing reads the certified export and
   has no separate fetch stage. Never change configuration during the cycle.
5. **Owner consent to the catch-up**, then run one detached `bash scripts/rank_and_push.sh` while
   the loop unit stays inactive; record its PID/process group and log. It runs staging → transition
   → collection → payout → finalize → export → capture join → export-bound re-finalize →
   readiness → pass one beside its hash → join → pass two → prepare. Acceptance is
   `RANK_AND_PUSH_PREPARED_ONLY=<request>` and exit 2 with request/pending
   pointer retained and installed bytes unchanged; other exit-2 failures are not acceptance.
   Before launching, cross-build from the tested tree with the bootstrap release recipe:
   `cargo build --release -p pe-bootstrap --features scenario --example classifier_v6_sample`,
   keeping the same Forge target/toolchain arguments and environment. Record the example executable's
   SHA-256 beside the tested tree. Right after finalize, before request preparation, run
   `<release-example>/classifier_v6_sample <finalized-candidate-side-cache>` for #739 AC1's
   deterministic wallet sample through an ordinary read-only connection. It compares selected IDs,
   all fourteen spool fields and certificate drops, and explains classifier-5 differences by their
   explicit rules. Keep its stdout JSON and exit status in the cycle's record; on any nonzero exit,
   stop the recorded wrapper process group before preparation. Pre-prepare abandonment stays available.
   Record the full candidate-through-prepare acceptance on the tested tree;
   activation/publication/retention and cadence complete acceptance after merge.
6. Merge only after green CI with an expected-head guard, coordinating the runtime-change window on
   [#588](https://github.com/sppburke/prediction-markets/issues/588) and
   [#694](https://github.com/sppburke/prediction-markets/issues/694). Acceptance transfers only across
   identical Forge runtime inputs: bootstrap's dependency closure, `Cargo.lock`, toolchain, wrapper
   scripts, `supabase_schema.sql` and configuration. If main moved, rerun the full gate on the merged
   tree; a runtime-input change invalidates affected acceptance, which must rerun with the prepared
   request unchanged. Documentation-only differences take their applicable checks. Install the
   main release built from that merged tree, recording identities and retaining the exact request
   through release step 5; verify main CI. Keep cutover at `prepare`.
7. **Owner consent to Supabase**, then apply `scripts/supabase_schema.sql` idempotently. It adds
   `ranking_batches.classifier_version`, `ranking_entries.history_through_unix`,
   `ranking_scope_drops` and `publish_ranking_batch_v2`, with no removals. Verify objects read-only:
   nullable historical fields, scope/cause constraints and primary key, cascading batch reference,
   RLS/anon reads and service-role-only execution. The v2 function preserves the original RPC's
   validation/idempotency/count checks and commits batch, entries and drops atomically; the original
   three-argument RPC stays for older releases.
8. Set `PE_RANK_SCHEMA_TWO_CUTOVER=1` and resume the pending-publication path. It activates and
   publishes exactly the saved request through `publish_ranking_batch_v2`, without a new clock or
   rebuilt request. Verify its classifier, scoring limits, entry coverage ends and scope rows as
   well as exact latest-batch/application checks. pe-service release 2 starts on its coordinated
   restart after this batch is applied; its code and deploy belong to #588, not this Forge release.
9. Recompute both drives' capacity headroom, retention horizon and stage forecasts from measured
   classifier-6 spool bytes, positions and print-pricing demand at the [shared floor](_GLOSSARY.md#ranking-horizon-floor).
   Set `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS` to the owner's ordinary-cycle choice. **Explicit owner
   restart consent** is required before setting flag `run` and starting the loop unit. Ordinary
   cycles kept the [interim freshness override](_GLOSSARY.md#catch-up-freshness) through the
   historical quiet-wallet re-read wave. **2026-10-31 update (#821):** new admissions defer no
   wallets; complete predecessors read incrementally each generation, historical deferred
   predecessors read in full, and older venue revisions require explicit full-read repair.
   **2026-11-03 update (#815):** the 15/5-minute loop's `.env` dropped the override between cycles
   once its glossary removal condition held, so its cycles use the canonical freshness bound.
   Observe three ordinary publications under the existing batch-application, membership-policy and
   service-health checks.

For each cycle record stage durations, rows read/written and commitments, drops and ignored records,
peak RSS, spool/export/spill/WAL bytes and both drives' free space. Collection timing separates fetch
completion, writer completion, blocked-producer time and final drain. Since #747,
`producer_blocked_ms` is the summed time individual wallet futures wait to send to the writer,
including overlapping waits; it is not comparable with earlier cycles' wall-clock blocked time.
Unfinished reads continue while other completions await a full queue. Report publication-to-publication
cadence; report the first ordinary cycle separately. Forecasts are not measurements. A cycle exceeding
the canonical freshness/cadence goal is reported to the owner the same day with options; closure needs
measured ordinary cadence meeting the owner's goal. Rollback before preparation uses the guarded
abandonment above; after preparation fix forward with a format-3-capable release.

### Fresh bulk root with deferred global uniqueness (#588)

The supervised `rank_and_push.sh` pipeline starts and resumes a qualifying bulk root itself,
using `cache-populate-activity-v2 --fresh-generation 1 --bulk-root --fixed-db …`, adding `--prior …`
for a legacy cycle. New roots read the immutable staging baseline without a prior. Admission is only
for a newly staged and migrated private candidate. Fixed, candidate and any legacy prior must be
distinct paths and inodes. The candidate must have no activity rows, receipts,
completed activity manifest, frozen-reference verification or finalized projection. Admission freezes
identity 5 in format 3, with no predecessor, the full wallet union, empty `repair_wallets` and the
empty certificate table's `certified_digest`. The same admission creates format-3 tables/triggers,
removes the empty named identity index and sets `PRAGMA user_version=-2`. This negative version is
reserved for the unfinished private layout; it is not an activity/parser/identity version or a
configuration key. Existing collections are never converted. Historical version-1 identities,
frozen-reference collections, ordinary collections without the flag, and every successor retain
immediate indexed uniqueness. New roots use acquisition-4 full reads with anomaly evidence and relaxed mapping acceptance.
Unfinished identity-4 roots keep acquisition 3 through resume and sealing. An unfinished identity-2 root keeps its frozen acquisition-2
contract through resume/sealing; it is never reinterpreted as acquisition 3.

New ordinary schemas use `idx_activity_groups_v2_source_trade_id`, a full single-column `BINARY`
unique index, in place of the automatic primary-key index. Historical primary-key schemas remain
supported unchanged. Bulk admission changes neither column types, `NOT NULL`/`CHECK` constraints,
rowids, nor the wallet/time/ID index. Only the two identity collision probes are skipped in the
admitted bulk state. Before a wallet writes any row, its bounded aggregate batch must contain unique
IDs. Transaction/data-version checks, strict inserts, wallet-index reads, ordering, atomic receipts
and exclusions still run.

After the serial writer drains, `collect_activity_v2` builds the named unique index with **plain
`CREATE UNIQUE INDEX`**, verifies its definition through `index_list`/`index_xinfo`, validates all
receipt commitments (with the historical acquisition-2 content checks for an older root), records
the completed manifest and archived identity, and restores
`user_version=2` in one transaction. A successful checkpoint/truncate follows. The build therefore
precedes successor admission and the successor's settled-end clock; no top-up freshness budget is
spent building the root index. A new format-3 root finalizes through the ordinary verified pass,
certifying each available wallet's recency and drops from its complete full receipt. A sealed
identity-2 root must first admit an identity-5 successor, even when fresh, so classifier 7 never
finalizes format 2. Frozen identity-4 successors retain classifier 6. It does not prove that later top-up, payout, ranking and preparation
fit the unchanged freshness limit.

Global duplicates, an existing index of the same name (even one with the right definition), index
I/O/build failure, content mismatch or manifest failure stop permanently with exit 1, retain committed
wallet rows/receipts and leave the generation incomplete behind the fence. No deduplication or
`IF NOT EXISTS` substitutes for the build. A stop before or during the build rolls back the sealing
transaction; rerun the **same bulk-root command** to validate/skip retained receipts and retry sealing.
Do not run migration again, manually set the schema version, delete WAL/SHM, transplant receipts,
or start a successor. A duplicate failure requires investigation; an unchanged retry fails again.
Once sealed, repeating the command reads the completed root idempotently. In binaries containing
the #588 fence and archive fix, `WalletCache` writable/read-only opens, purge archive attachments,
and guarded migration opens refuse unfinished roots with the recovery instruction. These cover
coverage, migrate, payout, finalize, activation, staging and ordinary/successor collection; only the
bulk collector opens the unfinished layout for mutation. The updated Python cache-opening boundaries
(ranking/export/publication, cycle snapshots, partial-wallet checks, token mapping and the research
diagnostics) also refuse it. The cycle target helper's explicit `--include-bulk-root` mode and the
wrapper's pre-staging version probe are read-only routing exceptions, not readiness certification.
Raw SQLite inspection remains an operator exception, never an alternate mutation owner.

**Required compatibility prerequisite.** Exclude all older binaries and script checkouts from these
cache paths before admission and throughout collection/sealing. In particular, the previous binary
at `d4ac7ef` rejects the reserved version through its normal writable `WalletCache` opener, but its
read-only coverage opener ignores it: missing legacy tables can produce zero gaps and report
`CLEAN`. Its existing-candidate `cache-stage-v2` path can succeed with `side_schema=-2`. The reserved
value cannot retroactively protect those entry points. While paused, verify the deployed binary's
reviewed build/hash and the scripts' revision, pin the supervisor and operator commands to them,
stop older processes, and disable old cron/unit/manual launch paths. Do not start or restore the
loop until this exclusion is established; do not roll back tooling while a bulk artifact exists.

**Final-build disk admission.** For the supplied estimate of 627 million physical aggregate rows,
budget approximately **50–60 GB finished index + 50–60 GB WAL + 100 GB sort scratch = 200–220 GB
additional free space before margin**, beyond the installed cache, collected candidate, exports
and other pipeline files. Legacy cutover also retains its existing prior; new cycles do not. These are decimal GB estimates from the independent
layout/I/O analysis, not measurements on Forge. Reusable database pages may reduce index allocation;
do not count them without measuring. Check database and scratch filesystems separately if different.
Keep additional operational margin for filesystem overhead, receipts and concurrent disk use.
The collector sets connection-local `temp_store=FILE` for the bulk path; select a sufficiently large
SSD directory with `SQLITE_TMPDIR` before process start. Do not use a RAM-backed `/tmp` for this sort.
Every bulk-root invocation, including a resume, first forces a small SQLite temporary-table spill on
a disposable connection before fetching any wallet. Failure is permanent and names SQLite's error,
the documented temporary-directory order and the sort-scratch requirement. Passing this probe proves
temporary-file creation and writes at admission; it does not reserve or prove the full disk budget.
SQLite documents the temporary-file directory selection and index metadata in
[temporary files](https://www.sqlite.org/tempfiles.html) and
[index_xinfo](https://www.sqlite.org/pragma.html#pragma_index_xinfo).
No automatic disk estimator, conversion driver or resource-tuning framework is introduced.
Capture available bytes, `dbstat` table/index sizes, free pages, WAL peak and build/checkpoint elapsed
time on Forge; the implementation tests do not establish throughput, duration or production capacity.

**Supervised sequence for a fresh Forge cycle.** Install and resume through the
[release procedure](#forge-release-deployment-and-rollback), establishing the compatibility and
disk prerequisites above. Preserve any interrupted cycle and its recovery artifacts. Keep the
persisted `.env` cutover setting at `prepare` until acceptance of the exact pending request;
installed schema-two caches use ordinary successors. Configure SSD scratch and verify final-build
headroom in the supervisor's environment before resuming the recorded run intent.

The zero-argument wrapper stages/migrates, discovers and activates, then asks
`candidate-targets --include-bulk-root` for the initial generation and durable eligibility. A new
root requires schema two, generation one, no existing collection identity, activity rows or receipts,
the exact named unique index with no primary-key layout, and the unfinalized private state with no
completed activity manifest, frozen verification or projection. A reserved-state root resumes only
with its identity-2, identity-4 or identity-5 generation-one root, no predecessor, and that same private state; retained
wallet rows/receipts are allowed. Rust still owns admission and fails closed. Ordinary interrupted
roots and unfinished successors use ordinary collection. Completed selected format-3 heads
skip wrapper collection re-entry; the always-run `--after-collection` check still selects an allowed
completion successor or an initial reserve-only top-up, or holds a stale later head. A completed
format-2 head first selects its ordinary successor (`initial + 1`) regardless of freshness. After a transient exit 75 the existing
supervisor re-enters the same cycle, skips staging/migration/discovery/activation for a fenced
candidate, and resumes bulk collection from its receipts. After sealing, linked successors
never receive `--bulk-root`. Payout, finalization and preparation keep their existing gates.
Exit 2 with `RANK_AND_PUSH_PREPARED_ONLY=…` stops the loop before activation; permanent failures also
stop it for investigation. Keep `prepare` until operator acceptance of the exact pending request.

**Forge temporary storage (host observation, 2026-09-18).** `SQLITE_TMPDIR` must point to large
SSD-backed writable storage; the live setting is `/mnt/t7/sqlite-tmp`. `/mnt/storage/tmp`
is on the USB stick.
The default `/var/tmp` is read-only with the root filesystem, and writable `/tmp` is too small.
The supervisor unit `pe-rank-loop.service` sets no `Environment`, but the wrapper exports
its whole `.env`, including `SQLITE_TMPDIR`, to the collector. Export it for manual
invocations/resumes from the same retained configuration.

**TRIM for Forge's cache drive (#904).** After a boot or replug Linux sends the USB drive under `/mnt/t7`
no UNMAP until its mode is set. `pe-t7-trim.timer` starts the service that sets it and trims `/mnt/t7`, on
Wednesdays at 13:00 beside the loop; while the mode is set, Linux's own weekly pass (early on Mondays)
trims it too. Check and undo are in [`deploy/systemd/README.md`](../deploy/systemd/README.md#pe-t7-trim). A
fresh run's staging hashes the whole installed cache (a resumed one can skip it): if a fresh staging after
the timer was enabled lacks the line `staging_fixed quick_check skipped: an accepted activation installed
these bytes`, undo it and investigate.

**Interrupted collection.** Use the retained cycle and exact paths through the
[release procedure](#forge-release-deployment-and-rollback). An unfinished bulk root resumes its
same command and receipts; never archive the cycle pointer, allocate a replacement candidate or
force a successor as part of deployment. A prepared request takes precedence over collection.

### Incremental top-up measurement and paused-cycle handoff (#648)

The carry/re-stamping measurements below describe historical format 2. For format 3, measure fetched
inserts, differing full replacements and failed-acquisition checks separately, plus the single
verified pass, spool and export; use the [#739 catch-up acceptance](#classifier-6-catch-up-and-coordinated-release-739).

The implementation fixtures prove acquisition/certification equivalence, crash atomicity and consumer
selection. They do **not** establish production throughput, disk budget or freshness acceptance.
The following measurement and deployment gates remain mandatory before calling the release publishable.
Use an authorized disposable candidate with representative wallet sizes, physical interleaving and
indexes. Preserve fixed/prior/cycle/request recovery artifacts throughout the measurement.

Capture table versus index bytes with `dbstat` before and after collection:

```sql
SELECT name, SUM(pgsize) AS bytes FROM dbstat GROUP BY name ORDER BY name;
```

Record the actual collector writer's startup log: `journal_mode`, `synchronous`,
`wal_autocheckpoint`, `page_size`, `cache_size`, `mmap_size`, SQLite version/source ID. This connection
retains its guarded opener and busy timeout, then applies the configured cache and mmap tuning
through `WalletCache::apply_connection_tuning`, including on resume. Use this writer log to verify
effective settings; a separate SQLite shell has its own connection-local settings. Per-wallet commits,
`synchronous=FULL` and automatic checkpoint settings remain unchanged.
Enable the `pe_bootstrap::cache_migration` debug log for wallet transaction elapsed time and carried
row counts (`activity predecessor verified`). Record all of:

- `/proc/<collector-pid>/io` read/write-byte deltas, device-counter deltas and elapsed time;
- WAL peak space and checkpoint progress/time across completed wallet transactions, including the
  largest wallet; SQL batching does not cap the wallet transaction's WAL;
- initial `1 → 2`, a same-width increment, and a SQLite integer-width boundary;
- validation, classification, hashing, export and ranking elapsed time separately.

A generation-only update preserves rowid and indexed values but dirties table pages; integer-width
changes can allocate additional space. If T is table-page bytes touched once, ideal carry writes
are approximately T to WAL plus T to the database. Add delta/index writes, replacements, repeated
page dirtying, splits, receipts, projections and filesystem amplification. Index-inclusive cache size
is not T. WAL file size is peak space, not cumulative writes. Do not claim a measured duration from
these sensitivity estimates.

Do not hold a long-lived candidate read transaction across wallet commits. WAL growth must stabilize
and checkpoint progress must continue; checkpoint starvation fails the gate. Reserve space for the
largest wallet, the candidate/prior and export, not just the automatic checkpoint threshold. Final
sealing still requires successful checkpoint/truncate and sidecar checks; never truncate WAL externally.
Require the complete production-sized top-up → preparation → activation path to fit the unchanged
freshness and measured disk budget. Preparation must accept actual trade/payout times with the full
union. Report any bottleneck and keep recovery evidence; never relabel clocks or relax gates.

For an interrupted handoff, install the combined release through the
[release procedure](#forge-release-deployment-and-rollback), preserving the authentic identities,
fixed/prior/candidate paths, payout target, cycle configuration and any prepared request. On resume,
a completed selected head skips re-entry, an unfinished head resumes, and a stale initial head may
receive a reserve-only linked top-up; completion and coverage obligations follow the ordered
rules above, without a successor-count cap. A stale later head holds before payout. Preparation
still requires `RANK_AND_PUSH_PREPARED_ONLY=...`, exit 2, retained pending state and unchanged fixed
bytes while cutover is `prepare`; unrelated exit-2 failures are not acceptance. Preserve any exact
prepared request through acceptance and resume rather than recreating it.

### Continuous Forge supervisor

Classifier 6 / format 3 changes no loop unit, flag or lock lifecycle. Its
[catch-up procedure](#classifier-6-catch-up-and-coordinated-release-739) owns the stopped installation,
detached one-shot acceptance, exact pending-request handoff and explicit owner restart consent.
The [interim `.env` freshness bound](_GLOSSARY.md#catch-up-freshness) covered catch-up and the
historical quiet-wallet re-read wave. As of 2026-10-31 (#821), no new quiet deferrals or weekly
full reads are scheduled, and on 2026-11-03 the 15/5-minute loop's `.env` dropped the override once
its glossary condition held.
Normal cycles use the canonical freshness checks, the owner's frozen activation batch and the one
[`MIN_TTR_SECS` scoring value](_GLOSSARY.md#ranking-horizon-floor), with batch limits taken from the
validated oracle manifest. Scope/coverage publication is atomic; the supervisor adds no special stage.

Production repetition is file-governed and runs the complete one-shot command
with exactly zero parameters each cycle. Before cutover, inventory and disable
every user/root crontab, systemd timer, or other supervisor that invokes
`rank_and_push.sh`; retain a backup for rollback. A scheduled one-shot must not
race this supervisor.

The Linux/Forge supervisor requires `flock`, `setsid`, an external `kill`, and
negative process-group signaling. It fails before taking its singleton lock or
launching a child if that preflight is unavailable.

The supervisor's process lifecycle and logging are owned by the user-mode
systemd unit `deploy/systemd/pe-rank-loop.service` (issue #521): output goes to
the journal, the script converts a stop signal into a clean numeric exit 143
(declared by `SuccessExitStatus=143`), and `loginctl enable-linger` starts the
unit at boot — the flag file still gates whether a boot-started supervisor
cycles. At boot the unit first waits for the repository's storage mount
(`ExecStartPre` path wait, issue #528); until the path appears the unit is
`activating`, and if it never appears within the unit's `TimeoutStartSec` the
start fails visibly with no main process and no automatic restart — inspect
the mount, then `systemctl --user start pe-rank-loop`. Install per `deploy/systemd/README.md`. There is no unmanaged fallback
launch: a detached supervisor would be a second production lifecycle, so if
user systemd is unavailable, fix the unit before running the loop.

```bash
cd ~/prediction-markets

# Enable the flag atomically, then hand lifetime to systemd.
loop_flag_tmp="data/eval-results/.rank_and_push.loop.$$"
printf 'run\n' > "$loop_flag_tmp"
mv "$loop_flag_tmp" data/eval-results/rank_and_push.loop
systemctl --user enable --now pe-rank-loop
```

The flag accepts exactly `run` or `stop`. Missing means a clean stop; empty or
any other value is fatal. The supervisor checks it before each attempt and every second
while waiting (retry backoff or idle):

```bash
# Graceful: finish the current attempt, then stop (unit ends inactive/exit 0).
loop_flag_tmp="data/eval-results/.rank_and_push.loop.$$"
printf 'stop\n' > "$loop_flag_tmp"
mv "$loop_flag_tmp" data/eval-results/rank_and_push.loop

# Immediate: systemd sends TERM; the supervisor TERM-signals the entire current
# one-shot process group, waits, escalates to KILL after its bounded grace, and
# exits 143. systemd's own KILL backstop fires at TimeoutStopSec=45.
systemctl --user stop pe-rank-loop
```

Status and logs: `systemctl --user is-active pe-rank-loop` and
`journalctl --user -u pe-rank-loop`. A non-75 child failure stops the
supervisor deliberately for diagnosis (`Restart=no`); restart with
`systemctl --user start pe-rank-loop` after resolving it.

After any successful child with neither recovery pointer, the supervisor waits 60 seconds through
the shared flag-aware wait helper before starting another cycle. A stop or missing flag exits
during that wait. A retained recovery pointer bypasses only this success wait; transient exit 75
keeps its separate 60-second flag-aware backoff.

After an immediate stop, verify no loop, wrapper, bootstrap, or ranking Python
descendant remains; the persistent `.rank_and_push_loop.lock`, `.rank_and_push.lock`, and
`wallet_cache.db.lock` inodes may remain, but no process may hold them; and SQLite
opens/read-checks cleanly. Do not unlink any lock inode or interpret old PID text as ownership.

Each zero-argument one-shot creates its run directory, then atomically writes
`data/eval-results/rank_and_push.cycle` after dependency preflight and run-lock
acquisition but before discovery, activation, or any other cache mutation. The
directory deterministically owns that cycle's activation batch ID. A direct
zero-argument invocation and the supervisor both honor an existing recovery
pointer rather than allocating a new run.

Exit 75 means a bounded transient operation (including the `market-scope` sweep, #784) exhausted its in-process retries or
the resolution audit was blocked (`blocked > 0 || clipped > 0`: a market whose
available venue truth could not be recorded — fetch failure, identity mismatch,
contradictory payload, unrecordable terminal state — or a repair-cap clip). The
loop waits 60 seconds while
checking the run flag once per second, then:

- If `rank_and_push.pending` exists, it takes precedence. Recovery replays the
  same content-addressed Supabase request and verifies publication; it does not rediscover,
  activate, backfill, export, rank, delete, reclaim, or checkpoint.
- Otherwise, if `rank_and_push.cycle` exists, the loop invokes the normal
  zero-argument command. The one-shot reuses the pointed run directory and
  deterministic activation batch, so retrying discovery, activation, backfill,
  events, or ranking cannot admit another activation batch. In the schema-two
  candidate lane a retry skips `winner-discovery` once the candidate records that
  batch, and `activate-next` still validates and reloads it (#788); the payout walk's
  slow-page timeout and retries are in the glossary (`clob_payout_request_timeout_secs`).
- Exit 75 without either pointer is fatal. Any nonzero code other than 75 is a
  permanent failure and stops the loop with the applicable pointer retained for
  diagnosis and an operator-directed retry.

Markets the venue itself has not resolved (open lagged/extended/inactive, or
closed with winner flags not yet posted) do NOT block publication: they are
counted in the audit summary (`lagged`/`extended`/`inactive`/`open_unknown`/
`pending`), write nothing, and are retried by later ordinary cycles because
audit membership derives from the absence of a resolution row. A blocked audit
retries without a loop-level cap and logs each blocked condition ID with a
typed reason; clipped overflow is identified by count only. To stop a
persistent retry, write the normal `stop` flag; the operator escape — manually
inserting a terminal NULL-winner row — is permitted only after independently
verifying the market terminal, with the evidence and source recorded, and never
for a merely open or pending market.

Both pointers are regular, non-symlink, one-line repository-relative paths and
are validated beneath `data/eval-results/cron-<UTC>/`. Successful completion
compare-and-clears only a pointer that still names the run being completed. If
the pointer changed or became malformed, the wrapper warns and preserves it.
Deployment and rollback use the [release procedure](#forge-release-deployment-and-rollback),
which preserves the original run intent and enablement before draining.

Inspect recovery state without changing it:

```bash
for pointer in \
  data/eval-results/rank_and_push.pending \
  data/eval-results/rank_and_push.cycle
do
  if [[ -L "$pointer" ]]; then
    printf '%s\n' "$pointer: unsafe symlink"
  elif [[ -f "$pointer" ]]; then
    printf '%s: ' "$pointer"
    sed -n '1,2p' "$pointer"
  else
    printf '%s\n' "$pointer: absent"
  fi
done
```

For a production cycle interrupted before this pointer contract was deployed,
do not simply start a new zero-argument run. First prove from the old run log
and SQLite audit that its `cron-<UTC>` directory maps to the already-committed
activation batch, prove no pipeline process or lock is live, and prove no
publication pointer conflicts. Only then atomically seed `rank_and_push.cycle`
with that exact repository-relative directory and start the current supervisor.
If any identity or liveness check is ambiguous, leave the loop stopped.

Each cycle logs `LOOP_CYCLE_START`, the child PID/process-group ID, the one-shot
`RANK_AND_PUSH_RUN_DIR=...` handoff, and `LOOP_CYCLE_END` with exit status.
Recovery additionally logs `LOOP_TEMPFAIL`, `LOOP_RESUME_START`, and
`LOOP_RESUME_END`, with `kind=publication-resume` or `kind=cycle-resume`.
The distinct supervisor lock prevents two loops from racing at a cycle boundary.

For classifier 6, apply `scripts/supabase_schema.sql` with owner consent at
[catch-up step 7](#classifier-6-catch-up-and-coordinated-release-739), before resuming publication.
It adds the nullable classifier/coverage fields, `ranking_scope_drops` and the service-role-only
`publish_ranking_batch_v2`; verify the new objects read-only. All five batch limits, scope drops and
coverage ends belong to the exact saved request and commit atomically with its entries. The original
three-argument function stays for older releases; the additions remain on rollback.

For the historical first publication-RPC deployment, the additive `ranking_batches.publish_key` column and unique
index preserve historical batches whose key is null. The service-role-only
`publish_ranking_batch` RPC creates/reuses the keyed batch and inserts all entries
inside one PostgreSQL transaction, so a failed request exposes neither a partial
epoch nor a duplicate epoch. If code rollback is required, restore the recorded prior binary/checkout
pair through the
[release procedure](#forge-release-deployment-and-rollback); the additive schema can remain in place.

Before allocating a new legacy schema-one production run, the wrapper captures the current
daily source watermark, pipeline versions, and configuration. If they exactly match a prior
full accepted capture, it prints `RANK_AND_PUSH_UNCHANGED_DAILY_WATERMARK=1` and exits
successfully before discovery, refresh, export, rank, or publication. An initial schema-one
cutover keeps this gate. Installed schema-two runs write a two-field lane record and start a
new cycle even on the same UTC day. An existing publication pointer takes precedence over the
cycle pointer, and either pointer takes precedence over this new-cycle check.

`pe-service` on the VPS picks up the new `latest_ranking` on its next refresh
(score-update-only). MEMBERSHIP follows `watchlist_membership_mode` (`_GLOSSARY.md`):
`knockout` (legacy — the maintenance tick's eviction/backfill is the sole membership
path) or `full_rerank` (each batch transition wholesale-replaces the live
SURVIVORS subject to [`active_watchlist_size`](_GLOSSARY.md#active-watchlist-size) — the cutover
production mode; the rows are read
from `ranking_entries` pinned to the triggering `batch_id`, never from the moving view, so
the applied rows and the committed marker name one batch, #542). Every read is
gated on the ranker's `survives` verdict (#518), so the published batch is a bench and
`active_watchlist_size` follows every survivor by default, or caps rank-ordered survivors
when explicitly bounded. A financial Start boots from the replayed Start-bound structural
membership;
a newer published batch is applied on a maintenance tick, subject to live admission filters.
Every post-boot addition on either path is prepared first
(#542/#544): its prior-market history is complete and its current positions pass the
five-step causal bracket before the orchestrator records the validation and the wallet is
published. A typed wallet failure defers that wallet and replans from the remaining ranked
survivors. Each accepted newcomer publishes its batch selection restricted to structural members
and ready wallets; every record proves exactly its additions. A later shared failure stops further
publication and retains acknowledged records, while knockout may publish decided evictions when no
record has carried them yet. Newcomers and eligible non-failed re-entries share one admission wave
per round using the existing wallet queue; failed re-entries wait in the closing call behind additions.
Capacity keeps its atomic contract. `active_watchlist_size` is
Supabase-authoritative ([default and valid values](_GLOSSARY.md#active-watchlist-size)) and is
polled at `config_poll_interval_secs`. Every read pins one batch and pages all survivors before
selection; a failed page or foreign batch id applies nothing. A grow selects from that pinned
set and validates all newly admitted wallets' prior-market
history and current positions before the atomic validation/membership swap; a shrink uses
the same atomic membership swap. Typed wallet deferrals allow a nonempty partial capacity result
to apply the requested cap. A zero-member result remains pending with no membership record;
invalid values, Supabase failures, and other shared errors keep the last-known-good target and
membership. Pending or failed requests retry independently on the capacity worker's next
30-second retry. Check
`status.json`: `watchlist_size` is actual membership and `watchlist_target_size` is the
last safely applied runtime target (`0` renders the every-survivor policy). The additive optional
`live` block reports
`pending_dispatch_seeds`, `ready_dispatch_seeds`, `fetched_at_unix` (last successful accounts
poll; `null` before one succeeds), `stale` (`true` past `live_accounts_stale_after_secs` —
no new live work is staged while stale, #514), `control_available` and `control_age_secs`,
and per-account `account_id, is_primary, enabled` (historical only), `requested_live_mode,
effective_live_mode, armed, credential_binding_ready`. `armed` means both observed modes are
`live_tiny`; control availability and credential readiness are separate order observations. Installing this runtime-capacity support
requires one normal `pe-service` restart; subsequent valid `service_config` edits hot-swap without
a restart.
Run28 fixed `k=25` and did not sweep watchlist width. Earlier fixed paper widths were
operator-directed experiments; the current all-survivor default is the #757 owner decision,
not a run28-backed N choice.

### 15/5-minute loop: seeded cache, switch and revert

A second checkout runs the same code with its own cache, flag, locks and cycle folders
(`~/prediction-markets-15m5m` → `/mnt/storage/prediction-markets-15m5m`, unit
`pe-rank-loop-15m5m`, cache `/mnt/t7/cache-15m5m`). Its `.env` adds:

```
PE_BOOTSTRAP_MARKET_RECURRENCES='["15m"]'      # participant discovery; ["15m","5m"] once the owner admits 5-minute traders
PE_RANK_MARKET_RECURRENCES=15m                 # ranking scope; 15m,5m only after gate F copies 5-minute markets
PE_BOOTSTRAP_LEADERBOARD_TOP_N=0               # leaderboard off
PE_BOOTSTRAP_DATADASH_API_URL=                 # datadash off
PE_RANK_RESEARCH_LINK_DIR=/mnt/storage/prediction-markets/data/eval-results
PE_RANK_CAPACITY_SAMPLE_SECS=10                # capacity samples for the drive-room margin
```

Each cycle records the recurrence settings and research link directory in
`cycle_configuration.json` and restores them on resume (meaning and defaults:
`_GLOSSARY.md`, `bootstrap_market_recurrences`, `rank_research_link_dir`). A retained
`rank_market_series` key stays recorded and is inert. The cache keeps complete histories,
read and certified as in the old loop; it differs only in which wallets it holds. Discovery
keeps the covered series and adds every listed series of the configured recurrences, reading
additions back to the coverage start, except series excluded by gate F's slug rule
(`ranker_market_scope`, #871), which leave the set. Ranking uses that coverage set by id, so a
catalog omission cannot shrink it. A new series changes the November research's frozen list and
requires a recorded owner decision before its merger can accept that cycle (`RANKING-PROTOCOL.md`).
Admitting 5-minute participants is a capacity decision: tens of thousands of wallets trade those markets each month,
many with long histories. Measure their certified sizes in the old cache first.

**2026-10-31 participant gate (#821).** Before installing or superseding the retained first
request, accept and archive the read-only full-window sweep and its hashes (`docs/27`), then
size the complete participant cohort and unfinished histories against available capacity. Infra
marks are permanent (owner, 2026-10-31 ~10 PM CT, #826; `docs/37` §6); name skipped and excluded
infra wallets in every cycle's report, and all unrepresentable-row exclusions until the parser fix
ships. If the preview no longer fits, hold for the owner. This release
changes no pe-service state or already-published batch.

**Checkout** (no downtime; the old loop keeps running), with this release:

```bash
git clone /mnt/storage/prediction-markets /mnt/storage/prediction-markets-15m5m
git -C /mnt/storage/prediction-markets-15m5m checkout --detach <release commit>
ln -s /mnt/storage/prediction-markets-15m5m ~/prediction-markets-15m5m && cd ~/prediction-markets-15m5m
python3 -m venv .venv && /mnt/storage/prediction-markets/.venv/bin/pip freeze > .venv/old-loop-freeze.txt
.venv/bin/pip install --only-binary=:all: -r .venv/old-loop-freeze.txt     # the old loop's exact set (Python 3.14)
install -D -m 0755 <the release's pe-bootstrap> target/release/pe-bootstrap   # the old checkout's binary
cp ~/prediction-markets/.env .env                                          # then append the settings above
echo 'PE_RANKER_PARQUET_DIR=/mnt/t7/parquet-15m5m' >> .env                 # its own export folder (see below)
mkdir -p data/eval-results /mnt/t7/cache-15m5m && : > data/wallet_cache.db.lock
ln -s /mnt/t7/cache-15m5m/wallet_cache.db data/wallet_cache.db
ln -s "$PWD/data/eval-results" /mnt/t7/cache-15m5m/eval-results              # the two lock aliases
ln -s "$PWD/data/wallet_cache.db.lock" /mnt/t7/cache-15m5m/wallet_cache.db.lock
install -m 0644 deploy/systemd/pe-rank-loop-15m5m.service ~/.config/systemd/user/
systemctl --user daemon-reload                                             # installed, not enabled; no flag yet
```

Each loop exports to its own folder: the copied `.env` names the old loop's export folder on
`/mnt/t7`, so the new checkout's `PE_RANKER_PARQUET_DIR` (the last assignment wins) points at
`/mnt/t7/parquet-15m5m`. The copied `SQLITE_TMPDIR` (`/mnt/t7/sqlite-tmp`) is shared, which is safe: it
holds only SQLite's temporary files, and only one loop runs at a time.

**Provisioning.** With both loops stopped, write the seed list (one wallet per line): every wallet in
pass 2's universe (`latency_shift_ranked.csv`) of each published cycle since gen 26, plus the wallets
with an admitted, payout-eligible 15-minute entry in the old loop's last `projection.parquet`, minus
the wallets the old cache tombstones or flags (record them). The research window's batches chose only
from those universes, and the frozen tools read each wallet from a later cycle's universe. Size it from the old cache's
certificates (the seeds' source rows × the old cache's bytes per source row), and run, from the new
checkout with its settings loaded:

```bash
cd ~/prediction-markets-15m5m && set -a && . ./.env && set +a
target/release/pe-bootstrap cache-init --db /mnt/t7/cache-15m5m/wallet_cache.db --wallets SEEDS \
  --drops-from /mnt/t7/cache/wallet_cache.db
```

It verifies the seed list and the old cache's certificates before taking the new cache's lock (bad
input leaves nothing behind), carries every non-empty cumulative drop the old cache's commitment
certifies (its certificates' and, if it was itself seeded, its carried rows still waiting; for any
wallet discovery may admit later), every tombstone and every infrastructure flag, activates exactly
the seeds, and appears at its path only when complete. A seed the old cache tombstones or flags is
refused. A rerun reports `already_initialized` only while the file is still that initialized,
never-collected cache (schema one, the same wallet rows, tombstones and carried drops, every table
that initialization does not write empty, and no wallet's collection fields set, since a collection
that stores no trades still stamps them); anything else is refused and left as it is. Carried drops are
history-guarded and committed inside the certificate digest after the certificates, so every stable
proof authenticates them; a wallet's first certificate takes its drops over and removes the carried
row. The original seeded root used `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS=0`. **2026-10-31
update (#821):** first publication also requires the full-window participant sweep and completion
below; a recorded batch of zero stays unchanged and cannot waive participant/coverage holds.

**Switch** (a publication boundary of the old loop; post on #588 first):

1. Stop the old loop at its next publication boundary: write `stop` to its flag only after that
   cycle has published (both pointers cleared, its `accepted_cycle_manifest.json` present), while the
   supervisor waits 60 s before the next cycle; or keep the boundary where the drive-limit watcher
   already stopped it. If the stop instead reaches the next cycle in a retry wait (that cycle retained),
   leave the loop stopped and inspect both pointers and that cycle's durable request and activation
   evidence: only when no request exists, set the cycle aside by the guarded abandonment under
   "Recovery" below; otherwise resolve it by the branch for its state (a prepared request resumes
   exactly with `--resume-pending`; an activation rename gap or unknown consumption takes those paths)
   and continue from the boundary that reaches. Confirm `LOOP_STOP`, no cycle or pending pointer, no
   `.forge_pause.json`, no descendants or locks; the old flag `stop` (atomic write, if it is not) and
   `systemctl --user disable pe-rank-loop`.
2. One `bash scripts/rank_and_push.sh --resume-pending` in the old checkout retires its displaced
   copy and spool; record `df -B1`.
3. Install and verify this release in the old checkout by "Forge release deployment" above while
   both loops are inactive (the pause helper sees every ranker process), and give its `.env` the
   same `PE_RANK_MARKET_RECURRENCES` as the new loop. Its coverage must keep the covered series
   set (less any series gate F's slug rule excludes, `ranker_market_scope`) before a revert can
   publish. Keep its flag `stop`.
4. Capacity: proceed only if free bytes ≥ 3 × S + the old loop's last payout tables, spool and
   exports + the operator reserve (`_GLOSSARY.md` `rank_capacity_operator_reserve_gb`), S being the seeds'
   certified complete-history size. These are estimates; the first cycle's samples record the actual first
   free bytes (written before anything is staged) and the lowest (everything the cycle consumed, SQLite's
   sort scratch included: SQLite unlinks those files as it opens them) and the visible files' peaks
   (installed, candidate, WAL, spool, exports). Right after the prepare run, before the publication resume,
   record `python3 scripts/capacity_sampler.py summarize <cycle>/capacity_samples.jsonl`: it qualifies the
   envelope only with `qualified: true` (every attempt ended, `unterminated_attempts` 0, and no gap within an
   attempt over 3 × the recorded sample interval; between attempts no wrapper ran). The summary holds
   sampled values: a peak between two samples can be missed. Otherwise, keep the margin from the estimate
   above and qualify the next cycle the same way, run as a one-shot under `prepare`.
5. `cache-init` as above (rerun it right before the first cycle: it must report
   `already_initialized`).
6. First cycle, supervisor off: set `PE_RANK_SCHEMA_TWO_CUTOVER=prepare` and
   `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS=0` in the new `.env`. The wrapper stages the side
   cache and holds before collection until participants and coverage are ready. Complete the
   accepted import, any missing discovery tail and named activation cohorts there as below. Run or
   resume the wrapper, and require `RANK_AND_PUSH_PREPARED_ONLY` (exit 2) with nothing published.
   Compare with the old loop's last batch; run the research tree's frozen `tools-v26f/merge_scopes.py` with gen 26's registered list
   and its recorded sha256 and a one-cycle inventory naming the prepared `market_scope.json` (it must
   exit 0); run `scripts/rank_cycle_manifest.py research-coverage --root
   /mnt/storage/prediction-markets/data/eval-results --since <gen 26's cycle> --candidate <the prepared
   cycle>` and explain every wallet it lists (an exclusion record is not coverage): a wallet missing
   because of the cache change (not seeded, excluded only by the new cache, or its history read
   differently) holds the switch for the owner, while one that only left the ranking window, or that
   ever carried an infra mark (#826), does not (whole universes churn between cycles; the frozen tools compare chosen wallets, with their
   registered fallback, and decide research coverage); record pe-service's mode. Then set `PE_RANK_SCHEMA_TWO_CUTOVER=1` in the new `.env` and
   run `--resume-pending` (a prepared request resumes only under `1`).
7. After pe-service applies the batch and research accepts the linked cycle, qualify nonzero
   admission from a nonempty named completion cohort whose **whole collection growth** is inside
   qualified prepare samples (step 4), with no collection outside sampled wrapper attempts. The
   original cycle batch and its stored requested count, including 0, stay unchanged. Reuse the
   first cycle's summary only if it meets that condition. Otherwise keep admission at 0 and run
   the next cycle as an operator-run one-shot under `prepare`: discovery stays enabled, its
   unadmitted participants hold before collection, and the retained side cache's previewed cohort
   is activated as below. No discovery-off cycle supplies qualification.

   Preview `activate-next`'s complete selection read-only (inactive, non-infra, non-tombstoned, in
   its preference order). Size complete histories from the old cache's certificates at its
   measured bytes per source row; report estimates for wallets it lacks separately. The historical
   planning sample's largest complete history was 27,080 rows read with `start=1`; that observation
   is not a history bound or a substitute for sizing the current cohort. If the remaining envelope
   fits, admit a positive named completion batch and compare its committed audit with the preview.
   Check and publish that exact prepared request (set `1`, then `--resume-pending`). Only a qualified
   summary containing that cohort's entire collection growth calibrates the admission count and
   margin by [`rank_min_free_gb`](_GLOSSARY.md#bootstrap-defaults-pe-bootstrap). Without a suitable
   measured cohort keep admission at 0; if it does not fit, hold for the owner.

   Before enabling supervision, regenerate and verify [#815](https://github.com/sppburke/prediction-markets/issues/815)'s
   task-6 artifact for the qualifying
   published cycle and completion cohort, the tested release, recorded staleness decision,
   measured margin and positive admission count. Preserve the original batch-0 record and the
   existing enable-intent recovery. Stop at a publication boundary as in step 1 before changing
   settings; verify `forge_pause.sh status` with this checkout, no descendants/locks or retained
   pointers, and no pause record left after restore. Write `run` atomically, enable/start
   `pe-rank-loop-15m5m`, and verify it active and enabled. Requalify a changed count or scope.
   Before **every** start, retry or manual collection recovery compare free space with the remaining
   envelope; a retained candidate that already exists is not protected by the copy-time gate.

**One-time retained-request supersession (#821, 2026-10-31).** This is an exception only for the
recorded first incomplete root's unconsumed prepared request (recorded SHA-256 `35a01e4d…f8c6`,
publish key `bfed342b…8ba8`), not a general request-rebuild path. Accept the sweep and sizing first.
Install the tested checkout and binary through the release procedure under one pause record,
using `PE_FORGE_CHECKOUT=/mnt/storage/prediction-markets-15m5m`, with `paused_complete`, no
descendants/held locks, no accepted record and no activation rename gap. Preserve the original
rollback pair; parser 2, classifier 6 and identity 4 remain unchanged.

While quiesced, query the recorded request's **exact full** `publish_key` in `ranking_batches`
using the cache-recovery owner's read-only lookup (`SupabasePublicationProbe` in
`crates/bootstrap/src/cache_migration.rs`):
`/rest/v1/ranking_batches?select=batch_id&publish_key=eq.<publish_key>&limit=1`.
Require a successful, valid zero-row answer and record it beside the request hash. A published
key, unavailable authority or invalid answer holds supersession. The 10/31 11:33 CT observation
was zero rows; an interrupted supersession must repeat the lookup using the preserved request.

Record one archive directory and the exact request/pending paths and hashes. Move **the recorded
request first**, record that move complete, then move **its pending pointer**, recording that move
complete. Moving the pointer first would let the wrapper rebuild it from the durable request.
Finish any interrupted pair from that record before invoking either recovery entry; refuse any
other request or pointer, preserve the archived request's bytes and publish key, and never restore
it for publication. Keep the cycle pointer and retained side cache. `restore` consumes only this
deployment's pause record and preserves its recorded stopped intent. Before supersession the
recorded prior checkout/binary can be reinstalled; afterward the old release cannot resume a
multi-successor chain, so stay paused on this compatible release and fix forward.

**Completion on the retained side cache.** Resolve `<side>` from `cache_stage.json`; every
command below uses `--db <side>`. Reload any recorded completion batch under its own stored
`requested_count`, regenerate its audit, and check members against `activated_count`; cohorts
are immutable. Import the accepted union with the cycle's recurrences, covered series set and floor,
and the sweep's accepted `--covered-from`/`--covered-through` (`docs/27`). Record kept-`infra`
skips. If coverage is still short of the window or closed print tail, restore frozen discovery
settings and run:

```bash
pe-bootstrap winner-discovery --db <side> --defer-activation \
  --participant-audit "$RUN_DIR/participant_audit.$$.$(date -u +%Y%m%dT%H%M%S%NZ).json" \
  --recurrences <cycle-recurrences> --end-date-min <cycle-floor>
```

Record its interval, floor, pages and status from the audit; on temporary failure rerun the command
with a newly generated audit path in the cycle folder (`RUN_DIR`). Never reuse an earlier path.
A participant hold needs activation, not another discovery read. Preview the full cohort and
recheck capacity, then use a command-scoped `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS=<count>` with
`activate-next --db <side> --batch-id <cycle>-complete --audit-csv <audit>`. Use `-complete-2`,
then further names for later cohorts; compare each committed audit with its preview. Keep `.env`
and the original batch at their recorded count, including 0. Resume the zero-argument wrapper
under `prepare`; it adopts linked successors until complete and covered, then reaches payout,
finalize, ranking and prepare. Capture capacity summaries immediately after each prepare attempt;
collection outside sampled wrapper attempts prevents qualification of its envelope. Check each
generation's duration and discovery's duration over the ranking scope before supervision.

**Recovery** follows the sections above: a failed `cache-init` reruns; a slow or failed root
resumes; a full drive during collection or finalization rolls the open transaction back and fails
the stage with the previous generation still installed (free space, then resume); during activation
or the publication tail it can leave an activation rename gap or the new generation installed:
preserve every recorded cache role, request and pointer, reclaim only verified disposable space, and
take the rename-gap resume or the exact-request recovery (with its consumption check where
required). A held head remains held on reruns: repair its cause on the retained side cache,
then use an explicit `--fresh-generation <head+1>` for a collection failure and let the wrapper
adopt the authenticated chain. Participant admission and coverage use the completion procedure
above. A prepared request resumes exactly, except for the one recorded supersession above.
Begin a guarded abandonment only once the loop's unit is inactive, so the pause it requires records
it inactive; set `PE_FORGE_CHECKOUT` to the 15/5-minute checkout for that pause, every `status` and
the restore. After the cycle is set aside, `forge_pause.sh restore` puts back the recorded flag and
enablement, leaves the unit inactive and deletes the pause record. `.forge_pause.json` must be absent before retirement or a fresh cycle: a
remaining record holds both (the wrapper exits 0 without retiring or admitting).

**Revert** (owner's choice): flag-stop and disable the new loop at a boundary; prove the old loop's
headroom (installed size + catch-up growth + spool + WAL + the operator reserve) with the new loop's cache and
research artifacts (cycle folders, links, requests, manifests, ranking CSVs) all kept. If it does not
fit, hold the revert and report the shortfall: every retained cache role stays at its recorded path
(activation and recovery need its regular files on one filesystem at the recorded paths); deleting any
of it needs the owner's yes. Record the old loop's admission setting and run its first cycle
under `prepare` with `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS=0`; until 11/30 01:00 UTC pass the frozen
merger check and `research-coverage` against it (the root holds the new loop's linked cycles; a wallet
missing because of the switch back holds the publication for the owner; one that ever carried an infra
mark is explained by #826 and does not); always run
`scripts/rank_cycle_manifest.py drops-cover --source
/mnt/t7/cache-15m5m/wallet_cache.db --target <the old loop's prepared candidate>`: any drop the
candidate does not keep as early holds the publication for the owner with both loops stopped (drops
are cumulative and never removed; catching up from the venue cannot restore a deleted trigger). Then set
`PE_RANK_SCHEMA_TWO_CUTOVER=1` and run `--resume-pending`, verify the publication, and once a summary
qualified (that cycle's, or the next one-shot's, as in step 7) set the old loop's `PE_RANK_MIN_FREE_GB`
from the latest qualified summary (its `.env` gets `PE_RANK_CAPACITY_SAMPLE_SECS=10` before that cycle),
then write `run` and `enable --now` the old loop with admission still 0. A nonzero batch, the recorded
one included, returns only through step 7's qualification procedure for that checkout and unit.

---

## Output artifacts

`rank_and_push.sh` writes each run's ranked CSVs, `market_scope.json` and
`ranking_publish_request.json` under an auto-timestamped
`data/eval-results/cron-<UTC>/` (override with `--out-dir`). The request records
the exact batch provenance, filtered entries, retention value, and content hash
used for retry/audit. During any incomplete zero-argument production cycle,
`data/eval-results/rank_and_push.cycle` contains the repository-relative run
directory and preserves the cycle's deterministic activation identity. During
an incomplete production publication,
`data/eval-results/rank_and_push.pending` contains one repository-relative path
to that request and takes recovery precedence over the broader cycle pointer.
Both are compare-and-cleared only after exact publication verification and an accepted
record (full legacy capture or fresh-lane lane record). Retire superseded artifacts to
`data/archive/`; never delete eval outputs — they are the audit trail for what
was published to `latest_ranking` and when.

Each full cycle also writes `activated_wallets.csv`. Its rows are derived from
the same run's durable SQLite activation batch; if CSV materialization fails,
rerun `activate-next` with that same logged batch ID and audit path to regenerate
the exact cohort without activating another batch.

### Supabase batch retention (#411)

The push appends one `ranking_batches` epoch (+ its `ranking_entries`) per run, so the
table grows unbounded. After a successful push, `push_ranking_to_supabase.py` prunes
`ranking_batches` to the newest `--keep-batches` rows (default **1080**, owned by
the `ranking_batches_retention` default in `docs/_GLOSSARY.md`; actual wall-clock
coverage depends on full-cycle duration under the continuous supervisor). CASCADE
removes their entries. `latest_ranking` reads only `max(batch_id)`, so pruning older
epochs never touches the live read path or the `wallet_live_stats_mv` matview — it is
storage hygiene, and it keeps enough epochs for the wholesale-swap-at-frequency-X replay.
The prune is best-effort: a failure logs a warning and does not fail the push (growth
stays bounded and self-heals on the next run). `--keep-batches 0` disables it for a
history-preserving research re-push.

---

## Adding new wallets

New-wallet discovery is **Step 0** of `rank_and_push.sh` (`pe-bootstrap
winner-discovery`: datadash and market participants; leaderboard depth zero). The wrapper
defers legacy immediate activation and records its controlled batch; participant holds can require
additional named completion batches on the retained side cache. Those wallets are collected and
ranked in the same cycle — there is no separate
manual-review gate. See `docs/27-WINNER-DISCOVERY-RUNBOOK.md` for the discovery
sources and their configuration.
