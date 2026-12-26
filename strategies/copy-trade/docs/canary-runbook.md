# The live canary

**The canary ships switched off. It buys with real money.** Before each run, get the owner's explicit words
for starting, arming, each buy and stopping (including kill). See [Production](../../../AGENTS.md#production).
Installation grants no permission to place keys, create or fund wallets or change allowances.

## How it differs from ordinary live trading

[Ordinary trading](service-runbook.md) uses account controls and encrypted bundles.
The canary has its own user, credentials, wallet, journal and socket. Each probe is a fill-or-kill buy.
**Keep organic trading off.** It makes its own [Winner-Follow](strategy.md) signals
for eligible Geopolitics markets without the usual 15-minute filter. It skips the check for trades between
activity and position reads. In `strategies/copy-trade/crates/service/src/`, `organic_canary.rs` caps `latest_ranking` survivors at
`WATCHLIST_LIMIT`. `supabase_reader.rs` checks `CANARY_RANKING_MAX_AGE_SECS` and `ACTIVE_WINDOW_HOURS`.

## Install or update while stopped

Use a clean repository root. Stop setup on error or mismatch. Record the BLAKE3 hash before staging.
```bash
export CARGO_TARGET_DIR=/mnt/data/cargo-target/<worktree>
git rev-parse HEAD  # Require the reviewed commit.
bash scripts/check_polymarket_sdk_vendor.sh  # Expect OK.
cargo build --locked --release -p pe-service --bin pe-service-live-canary  # Expect a release build.
b3sum "$CARGO_TARGET_DIR/release/pe-service-live-canary"
```
Stage the binary with `strategies/copy-trade/deploy/systemd/pe-service-live-canary.service` in a root-only directory on the server, which
needs `b3sum` too.
Use root Bash there, one line at a time. Replace `<placeholders>`. Restore both variable lines on reconnect.
```bash
unit=pe-service-live-canary user=prediction-edge-canary conf=/etc/prediction-edge-canary
state=/var/lib/$unit bin=/usr/local/bin/$unit
systemctl show "$unit" -p LoadState -p ActiveState -p UnitFileState
[[ ! -e $state/canary.log ]] || echo 'Stop for recovery'
```
Require `loaded`, `inactive` and either `static` or `disabled`. Allow `not-found` only before first install.
If the journal exists, **stop**. Keep it, the binary, config, cards and credentials even after closure.
Use them for recovery. A new build or campaign needs separately approved fresh state.
```bash
id "$user" || useradd --system --user-group --no-create-home --shell /usr/sbin/nologin "$user"
install -d -o root -g root -m 0700 "$conf"
install -o root -g root -m 0755 "$unit" "$bin" && b3sum "$bin"  # Match the release hash.
install -o root -g root -m 0644 "$unit.service" "/etc/systemd/system/$unit.service"
systemd-analyze verify "/etc/systemd/system/$unit.service" && systemctl daemon-reload
systemctl show "$unit" -p LoadState -p ActiveState -p UnitFileState -p User -p Group -p Restart
```
Verify user, group and unit states. `Restart=no` prevents automatic restarts. Recheck after interruption.

## Prepare an authorized campaign

Before hashing cards, choose fee-free binary Geopolitics markets on standard V2 with `negRisk=false`.
Require `seconds_delay=0` in `/markets/<condition-id>`. Ignore compact `itode`. Reject any `fd` curve.
Choose at least the market minimum. From the best ask, the book must offer all approved shares within the
inclusive `minimum_fill_price()` and exclusive `maximum_fill_price()` bounds in
`strategies/copy-trade/crates/service/src/bin/pe-service-live-canary.rs` and at most `worst_price`. Check
the allowance and bankroll limits in `platform/risk-engine/src/lib.rs`.
Keep allowance within `CANARY_MAX_ALLOWANCE`. Shares times the limit price must fit the remaining allowance
and commitment, `CANARY_MAX_ORDER_DEBIT` and the bankroll limit `CANARY_PER_TRADE_CAP_BPS`.

Fill [the template](../deploy/systemd/canary-boot-config.example.json) with the full commit, two uppercase
letters for the outbound IP's country and both attestation hashes. While stopped, install the config,
then one reviewed resolver card (settlement rules) per condition. Repeat from `card=` for each card.
```bash
install -m 0600 -o root -g root '<boot.json>' "$conf/canary-boot-config.json"
install -d -m 0700 -o "$user" -g "$user" "$state" "$state/resolvers"
card="$state/resolvers/<condition-id>.json"
tmp=$(mktemp -d "$state/.check.XXXXXXXX") && "$bin" resolver-card validate-install '<card.json>' "$tmp/card"
[[ -e $card ]] || ln -T "$tmp/card" "$card"
cmp "$tmp/card" "$card" && chown "$user:$user" "$card" && stat -c '%U:%G %a' "$card"
```
Record each card hash. Expect a silent comparison, canary owner and group, and mode 600. After interruption
preserve existing files and repeat from `card=` to revalidate outside the inventory. Stop on any mismatch.
```bash
"$bin" artifact-identity "$conf/canary-boot-config.json" "$state/resolvers"
```
Match `binary_blake3` to the release hash. The commit comes from config. Check it and both client digests
against the build. Map `binary_blake3`, `boot_config_blake3` and `resolver_inventory_blake3` to
`binary_hash`, `config_hash` and `resolver_inventory_hash` in that order. Freeze the files.

Use [canary.rs](../crates/execution-core/src/canary.rs) for both root-only JSON approvals. Omit secrets. Set
`schema_version` to `1` in both. Use integer millionths for collateral and shares. In `CampaignAuthorization`,
bind hashes, commit, owner signer, country and attestations. Match the client's deposit wallet and standard V2
spender exactly, including case. Set ID, allowance, issue and expiry within `CAMPAIGN_MAX_DURATION_SECS`.
Use `CAMPAIGN_START_COLLATERAL`, `CAMPAIGN_MAX_COMMITMENT`, `PROBE_POST_LIMIT` and `ORGANIC_POST_LIMIT`.

With placement approval, install the unit's other seven `LoadCredential` files as root, mode 0600.
Arming requires the exact balance and allowance, standard spender only, matching country, a passing
geoblock check, `closed_only` false and no open orders, trades or positions. Even probes need complete
[Data API](../../../docs/sources.md) `/positions` pages. Verify access (on the host, not checkable here) or stay off.

## Run and review one probe at a time

**Never start to inspect state.** Replay can resume `organic_armed` buys with no pending order or kill latch.
Only start here for a fresh campaign. If interrupted or unsure, [recover](#stop-orders-and-recover).
```bash
systemctl start "$unit"  # Wait for /run/pe-service-live-canary/control.sock
"$bin" status
# Require state.stage inactive, zero posts, no campaign ID, pending attempt or kill latch.
# Record a unique ID per action. Reuse it only for an identical retry. Never resend an uncertain buy.
PE_CANARY_COMMAND_ID='<arm-id>' "$bin" arm-probes '<campaign.json>'
PE_CANARY_COMMAND_ID='<check-id>' "$bin" reconcile
```
Require `probes_armed`, fresh `last_reconciliation_at` and no recovery errors. In `ProbeAuthorization`,
copy `campaign_id` and `campaign_authorization_hash` from state. Set `probe_ordinal` to `probe_posts + 1`.
Supply condition, outcome, token, card hash, expiry, shares and `worst_price`. Set `maximum_collateral`
to shares times `worst_price`. Start with `authority_hash` set to `""`. Insert the result and rerun to match.
```bash
"$bin" authority-hash probe '<probe.json>'
```
Recheck price, size and limits. Run status even if the buy reports an error. It may have filled.
```bash
PE_CANARY_COMMAND_ID='<buy-id>' "$bin" probe-buy '<probe.json>'
"$bin" status
```
A recorded skip can return success. It needs no review, slot or debit. A reservation uses a slot and
adds shares times the limit price to `committed_debit` even if unfilled. Review only at `pending.phase` =
`review`. Save the report in the journal that moved this order to `review`, usually `post_return`, else a later
periodic one. Match fills by order hash to authenticated venue records.
Periodic checks can remove the report from status. The review hash uses the latest check and may omit it.
```bash
PE_CANARY_COMMAND_ID='<review-id>' "$bin" review-probe '<campaign-id>' '<ordinal>'  # Use probe_posts.
```
Require `pending` null and a new `reviewed_probe_hashes` entry. Kill or restart can clear `pending` alone.
Keep probes without a review hash unresolved. At `organic_ready`, save the ordered array and hash it.
```bash
"$bin" authority-hash reviewed-probes '<hashes.json>'  # Expect evidence_bundle_hash.
```

## Stop orders and recover

At campaign end or on uncertainty, block orders and save status. Skip these commands if already stopped.
```bash
PE_CANARY_COMMAND_ID='<kill-id>' "$bin" kill
"$bin" status
```
Without a campaign ID, kill blocks only this process. It records no latch or final check.
With a campaign, kill can succeed despite a failed venue check. Require `kill_latched` and
`shutdown_reconciliation_succeeded` true, `reconciliation_failed` false and `pending` null.
Once `shutdown_reconciliation_designated` is true, manual checks, periodic checks and shutdown reuse
the result, even a failure. Stop even if kill or checks fail. Keep orders blocked.
```bash
systemctl stop "$unit"  # SIGTERM blocks new orders, as does SIGINT.
systemctl show "$unit" -p ActiveState -p Result
```
Expect `inactive` and `success`. A failed check or pending attempt can leave the unit failed.
`strategies/copy-trade/crates/service/src/bin/pe-service-live-canary.rs` sets `SHUTDOWN_WORK_DEADLINE_SECS` and
`SHUTDOWN_DEADLINE_SECS`. The unit sets `TimeoutStopSec`.

Before recovery startup, prove orders are blocked. `closed_observing` blocks orders. Restore matching files.
A restored campaign checks the venue at startup. If replay reports truncation, no startup check ran.
Preserve the journal and escalate for offline recovery. Get fresh authenticated orders and trades.
Account for positions, settlement, separately approved external redemption, allowance and cash.
Ordinary payouts require distinct nonblank token IDs and distinct nonblank outcome labels. Canary recovery
uses one `winner=true` flag without checking closure or prices. Keep 50/50 payouts unresolved and orders
blocked even after redemption. Escalate for recovery. Pending attempts, open debits or `recovery_unresolved`
block closure. Keep the journal, credentials, approvals, receipts, files, status and evidence secure.
