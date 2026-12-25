#!/bin/bash
# Runs on the trading server, in the folder that release_pe_service.sh made for this launch: the build, these scripts, the
# log and the receipts. Installs one pe-service build in one process that holds the deploy lock from the first check to the
# last. It changes the program only, never settings or data.
# The link ~/pe-deploy/unfinished names the folder of a deployment that has begun to stop the service and has not ended.
# While it exists, the next launch, of whatever build, takes that deployment over: it copies the receipts, moves the link to
# its own folder and goes on from what is installed and running. Without it the service must be running normally:
#   another build serving -> checks, checkpoint preparation with the new build, process census, stop
#   another build, stopped -> census, swap
#   this build, stopped    -> checks, census, enable and start
#   this build running     -> accepted only after a census, an ownership proof and the final checks
# Until the stop, a failure leaves the old service serving. From the stop to the start the unit stays disabled and
# stopped. A failed enable or start disables it again. If the service does not become ready or its trade feeds do not come
# up, it is stopped; after any other failed final check it keeps running, for the operator to judge.
# recovery-required holds an entry while the outcome of a start is unproven; until it is resolved, nothing is swapped or
# started. A start is tried once: after an unproven one, find out what happened, recover as strategies/copy-trade/docs/service-runbook.md describes, then archive
# attempt.t0us and remove recovery-required.
# --check needs the service running normally and ends before the checkpoint preparation.
# Never prints .env values: paths go into variables, and commands that take one have their errors suppressed.
# usage: deploy_pe_service.sh <revision> <blake3> <blake3 of the installed build that the launcher found> [--check]
set -uo pipefail
REV=${1:?} B3=${2:?} FOUND=${3:?} CHECK=${4-}
here=$(cd "$(dirname "$0")" && pwd) unfinished=/home/sean/pe-deploy/unfinished
STAGED=$here/pe-service
trap 'rm -f "${here:?}/pe-service"' EXIT # every launch brings its own copy of the build
say() { printf '%s %s\n' "$(date -u +%FT%T.%3NZ)" "$*" | tee -a "$here/deploy.log"; }
fail() { say "STOP: $1"; exit "${2:-1}"; }
hash() { local h; h=$(sha256sum < "$1" 2>/dev/null) || return 1; printf '%s\n' "${h%% *}"; }
redact() { sed -E -e 's#(https?|wss?)://[^[:space:]"]*#<url>#g' -e 's#/[^[:space:]"]+#<path>#g'; }
publish() { cat > "$here/.$1.tmp" && mv -f "$here/.$1.tmp" "$here/$1"; } # atomic receipt: $1 name, stdin content; callers check
record_recovery() { # $1 reason: appended and synchronized
  printf '%s %s (unit %s); recovery required before any start\n' "$(date -u +%FT%TZ)" "$1" \
    "$(systemctl show pe-service -p InvocationID -p ExecMainStartTimestamp -p ExecMainCode -p ExecMainStatus 2>&1 | tr '\n' ' ')" \
    >> "$here/recovery-required" && sync -f "$here/recovery-required"
}
exit_latch() { # before disabling or stopping the stopped new binary's unit: record an exit 78 or an unreadable status
  local status; status=$(systemctl show pe-service -p ExecMainStatus --value 2>/dev/null) || status=unreadable
  case "$status" in
    78) record_recovery "exit 78 of ${1:-the new binary}" || return 1 ;;
    ''|*[!0-9]*) record_recovery "the last exit status of ${1:-the new binary} could not be read [$status]" || return 1 ;;
  esac
}
active() { [ "$(systemctl is-active pe-service 2>/dev/null)" = active ]; }
enabled() { [ "$(systemctl is-enabled pe-service 2>/dev/null)" = enabled ]; }
resolved() { # the outcome of the last start is known
  [ ! -e "$here/recovery-required" ] && [ ! -e "$here/attempt.t0us" ] \
    || fail "the last start is unresolved ($(tail -n 1 "$here/recovery-required" 2>/dev/null)): find out from the journal how it ended, recover as strategies/copy-trade/docs/service-runbook.md describes, then archive attempt.t0us and remove recovery-required in $here" 37
}
normalize_stopped() { # the unit of an unfinished deployment is not active: record an exit 78, then make sure it is disabled and stopped
  ! active || return 0
  exit_latch "the installed binary" || fail "its last exit was 78 or unreadable and could not be recorded" 36
  if ! stopped; then
    sudo -n systemctl disable pe-service >/dev/null 2>&1
    sudo -n systemctl stop pe-service >/dev/null 2>&1
    [ "$(systemctl is-active pe-service 2>/dev/null)" != failed ] || sudo -n systemctl reset-failed pe-service >/dev/null 2>&1
    stopped || fail "the unit of an unfinished deployment could not be disabled and stopped" 12
  fi
}
begin() { # from here on this folder holds the state of a deployment that has not ended
  ln -sfn "$here" "$unfinished.new" && mv -T "$unfinished.new" "$unfinished" && sync -f "$unfinished" || fail "the deployment could not be marked as begun"
}
finish() { # $1 what was achieved
  say "$1"
  rm -f "${unfinished:?}" && sync -f /home/sean/pe-deploy || fail "the deployment is done, but $unfinished could not be removed"
  say DEPLOY_DONE
  exit 0
}
backup() {
  local bak=target/release/pe-service.bak-${installed:0:12}
  if [ ! -f "$bak" ]; then
    cp -p target/release/pe-service "$bak.tmp" 2>/dev/null && mv -T "$bak.tmp" "$bak" || fail "backup copy failed"
  fi
  [ "$(hash "$bak")" = "$installed" ] || fail "backup is not the installed binary"
  [ -e "$here/replaces" ] || echo "$PWD/$bak" | publish replaces || fail "receipt replaces failed" # taken over: what served before it all began
}
open_attempt() { # $1 what: this attempt's own latch entry, recorded before enable or verification
  date +%s%6N | publish attempt.t0us && sync -f "$here/attempt.t0us" || fail "receipt attempt.t0us failed" 38
  record_recovery "activation attempt $(cat "$here/attempt.t0us") began; $1" || fail "the attempt latch could not be recorded; nothing started" 38
}
clear_attempt_latch() { # removes this attempt's own entry only when nothing else is recorded
  [ -e "$here/recovery-required" ] || return 0
  python3 - "$here/recovery-required" "activation attempt $(cat "$here/attempt.t0us" 2>/dev/null) began;" <<'PY' || return 1
import sys
lines = [line for line in open(sys.argv[1], "rb").read().split(b"\n") if line]
sys.exit(0 if lines and all(sys.argv[2].encode() in line for line in lines) else 1)
PY
  rm -f "$here/recovery-required" && sync -f "$here"
}
retire_attempt() { # a failure before `start` was proven: archive this attempt's receipt so a retry may start
  local t; t=$(cat "$here/attempt.t0us" 2>/dev/null) || return 1
  mv -T "$here/attempt.t0us" "$here/attempt.$t.before-start" && sync -f "$here"
}
undo_enable() { # a failure before `start` was issued: disable again before any fallible check; this attempt's latch and
                # receipt go only once the unit is proven disabled and stopped. Sets $undone for the failure message.
  if sudo -n systemctl disable pe-service >/dev/null 2>&1 && stopped; then
    if ! clear_attempt_latch; then undone="unit disabled again; recovery-required kept (other entries)"
    elif ! retire_attempt; then undone="unit disabled again; the attempt receipt could not be archived, so a retry is refused until it is"
    else undone="unit disabled again"; fi
  else
    undone="the unit could NOT be confirmed disabled and stopped ($(systemctl is-enabled pe-service 2>&1)/$(systemctl is-active pe-service 2>&1)); recovery-required kept"
  fi
}
same_activation() { # the invocation step 6 verified still runs the desired binary
  active && [ "$(main_pid)" = "$npid" ] \
    && [ "$(systemctl show pe-service -p InvocationID --value 2>/dev/null)" = "$inv0" ] \
    && [ "$(systemctl show pe-service -p NRestarts --value 2>/dev/null)" = "$restarts" ] && [ "$(running_hash)" = "$DESIRED" ]
}
verified_clear() { # immediately before clearing: the same active invocation still runs the desired, owned binary
  same_activation || fail "the verified activation changed before its latch was cleared; recovery-required kept" 39
  ( . "$here/generation_common.sh" && verify_installed_unit_owner ) >> "$here/deploy.log" 2>&1 \
    || fail "ownership proof failed before the latch was cleared; recovery-required kept" 39
  same_activation || fail "the activation changed during the ownership proof; recovery-required kept" 39
  clear_attempt_latch || fail "activation verified, but $here/recovery-required holds other entries (the unit keeps running; inspect them)" 39
}

exec 9</home/sean/.pe-deploy.lock && flock -w 5 9 || fail "another deployment is running" # a launcher holds it for an instant
find /home/sean/pe-deploy -mindepth 2 -maxdepth 2 -name pe-service -mmin +60 -delete # copies that interrupted launches left
cd /home/sean/prediction-markets || exit 1
umask 077
envpath() { local v; v=$(grep -E "^$1=" .env 2>/dev/null | tail -1 | cut -d= -f2-); v=${v%\"}; v=${v#\"}; realpath -e -- "$v" 2>/dev/null; }
PAPER_DB=$(envpath PE_PAPER_STATE_DB_PATH) || fail "paper-state path unreadable"
STATUS=$(envpath PE_STATUS_PATH) || fail "status path unreadable"
SRC_LOG=$(envpath PE_SOURCE_EVENT_LOG_PATH) || fail "source log path unreadable"
census() { bash "$here/pe_service_census.sh" --config smoke-test/service.toml \
  --cwd-root /home/sean/prediction-markets --binary target/release/pe-service \
  --binary-glob 'target/release/pe-service*' --binary-glob '/home/sean/pe-deploy/*/pe-service' "$@"; }
census_clear() { # $1 receipt name, then census args; exit 0 is the only clear result
  local name=$1; shift; census "$@" > "$here/census.$name.jsonl" 2> "$here/census.$name.stderr"; local c=$?
  say "census $name exit=$c: $(tail -1 "$here/census.$name.jsonl" | redact)"
  [ "$c" = 0 ] || fail "census $name not clear (see $here/census.$name.jsonl)" 21
}
show() { systemctl show pe-service -p MainPID -p InvocationID -p ExecMainStartTimestamp -p NRestarts -p ExecStart \
  -p WorkingDirectory -p FragmentPath -p DropInPaths -p UnitFileState -p WantedBy -p Restart -p RestartUSec -p KillSignal 2>/dev/null; }
unit_def() { grep -E '^(ExecStart|WorkingDirectory|FragmentPath|DropInPaths)=' "$1" | sed -E 's/ ; ignore_errors=.*//'; }
policy_check() { # unit policy other than enablement, against the immutable preflight baseline
  [ -s "$here/unit.preflight" ] || fail "unit baseline missing: rerun with the old service serving" 30
  show > "$here/unit.policy.$1" || fail "unit read failed"
  local kv; for kv in Restart=on-failure RestartUSec=10s KillSignal=2; do
    grep -qx "$kv" "$here/unit.policy.$1" || fail "unit policy drift: $kv"
  done
  # WantedBy comes from the install link, which the guarded disable removes; check it only while enabled.
  if enabled; then
    grep -qx WantedBy=multi-user.target "$here/unit.policy.$1" || fail "unit policy drift: WantedBy=multi-user.target"
  fi
  diff <(unit_def "$here/unit.preflight") <(unit_def "$here/unit.policy.$1") >/dev/null || fail "unit definition changed since preflight"
}
config_unchanged() {
  [ -s "$here/config.sha" ] || fail "configuration baseline missing: rerun with the old service serving" 30
  local now; now=$(hash .env) && now="$now $(hash smoke-test/service.toml)" || fail "configuration unreadable" 30
  [ "$now" = "$(cat "$here/config.sha")" ] || fail "configuration changed since preflight" 30
}
stopped() { [ "$(systemctl is-enabled pe-service 2>/dev/null)" = disabled ] && [ "$(systemctl is-active pe-service 2>/dev/null)" = inactive ] \
  && [ "$(systemctl show pe-service -p MainPID --value 2>/dev/null)" = 0 ]; }
still_serving() { active && [ "$(main_pid)" = "$pid" ] || fail "the old service stopped or restarted during the checks; it was not touched"; }
main_pid() { systemctl show pe-service -p MainPID --value 2>/dev/null; }
running_hash() { local pid; pid=$(main_pid); [ -n "$pid" ] && [ "$pid" != 0 ] && hash "/proc/$pid/exe"; }
guard_stop() { # $1 receipt name. Idempotent: fresh census first, disable so a crash cannot relaunch, then stop
  local pid; pid=$(main_pid)
  if [ -n "$pid" ] && [ "$pid" != 0 ]; then census_clear "stop-$1" --allow "$pid"; else census_clear "stop-$1"; fi
  sudo -n systemctl disable pe-service >/dev/null 2>&1 || fail "disable failed" 10
  sudo -n systemctl stop pe-service >/dev/null 2>&1 || fail "stop failed (unit disabled)" 11
  local _; for _ in $(seq 1 30); do stopped && break; sleep 1; done
  stopped || fail "unit not disabled, inactive and without a MainPID" 12
  if [ -n "$pid" ] && [ "$pid" != 0 ] && [ -e "/proc/$pid" ]; then fail "process $pid still present" 12; fi
  say "guarded stop $1 done"
}

DESIRED=$(hash "$STAGED") && chmod 0755 "$STAGED" && "$STAGED" --verify-staged-identity "$REV" "$B3" >> "$here/deploy.log" 2>&1 \
  || fail "the staged build is not $REV"
installed=$(hash target/release/pe-service) || fail "installed binary unreadable"
target/release/pe-service --verify-staged-identity 2>/dev/null | grep -q " artifact_blake3=$FOUND" || fail "another deployment has changed the installed build since this launch began; launch again"
if [ -e "$unfinished" ]; then
  [ -z "$CHECK" ] || fail "--check needs a finished deployment; this one is not: $(realpath "$unfinished")"
  before=$(realpath "$unfinished")
  for receipt in unit.preflight config.sha replaces status.before.json stop.t0 start.t2 attempt.t0us recovery-required; do
    [ ! -e "$before/$receipt" ] || cp -p "$before/$receipt" "$here/" || fail "the receipts of $before could not be copied"
  done
  begin
  say "took over the unfinished deployment in $before"
  normalize_stopped
else
  [ "$installed" != "$DESIRED" ] || fail "this build is already installed"
  active && enabled || fail "the service is not running normally, and no deployment is unfinished; nothing was changed"
fi
! active || [ "$(running_hash)" = "$installed" ] || fail "the running program is not the installed one; the service was not touched"
say "deploy ${DESIRED:0:12} (revision ${REV:0:12}): installed=${installed:0:12} active=$(systemctl is-active pe-service 2>/dev/null)"

if [ "$installed" != "$DESIRED" ]; then
  resolved
  if active; then
    say "step 3: preflight (old service keeps serving)"
    pid=$(main_pid)
    # Enabled, unless our own guarded stop was interrupted between disable and stop.
    enabled || [ -f "$here/stop.t0" ] || fail "unit not enabled"
    [ -s "$here/unit.preflight" ] || { show | publish unit.preflight || fail "receipt unit.preflight failed"; }
    [ -s "$here/config.sha" ] || { c1=$(hash .env) && c2=$(hash smoke-test/service.toml) || fail "configuration unreadable"; \
      printf '%s %s\n' "$c1" "$c2" | publish config.sha || fail "receipt config.sha failed"; }
    policy_check preflight
    config_unchanged
    [ "$(stat -c %d target/release)" = "$(stat -c %d "$here")" ] || fail "target/release and $here are on different devices"
    jq -c '{revision,bankroll,open_positions,fills_total,last_event_seq,watchlist_size}' "$STATUS" > "$here/.sp.tmp" 2>/dev/null \
      && mv -f "$here/.sp.tmp" "$here/status.preflight.json" || fail "status read failed"
    tee -a "$here/deploy.log" < "$here/status.preflight.json"
    if [ -n "$CHECK" ]; then
      census_clear check --allow "$pid"
      still_serving
      say "CHECK_DONE: nothing speaks against this build before the checkpoint preparation; the service was not touched"
      exit 0
    fi
    say "step 3: checkpoint preparation with the staged binary"
    if "$STAGED" --prepare-source-checkpoint --paper-state "$PAPER_DB" \
      > "$here/checkpoint-prepare.stdout" 2> "$here/checkpoint-prepare.stderr"; then
      echo 0 | publish checkpoint-prepare.exit || fail "receipt checkpoint-prepare.exit failed"
    else
      s=$?; echo "$s" | publish checkpoint-prepare.exit || fail "receipt checkpoint-prepare.exit failed"
      tail -5 "$here/checkpoint-prepare.stderr" | redact
      fail "checkpoint preparation exited $s"
    fi
    grep 'source checkpoint published' "$here/checkpoint-prepare.stdout" > "$here/checkpoint-receipt.txt" \
      || fail "checkpoint preparation reported no published receipt"
    redact < "$here/checkpoint-receipt.txt" | tee -a "$here/deploy.log"
    census_clear serving --allow "$pid"
    say "step 4: stopping the old service"
    cp "$STATUS" "$here/.status.before.tmp" 2>/dev/null && mv -f "$here/.status.before.tmp" "$here/status.before.json" \
      || fail "status snapshot failed"
    backup
    still_serving
    begin
    ! enabled || date +%s.%N | publish stop.t0 || fail "receipt stop.t0 failed" # not when resuming a stop that got as far as the disable
    guard_stop old
    say "stopped $(echo "$(date +%s.%N) - $(cat "$here/stop.t0")" | bc) s after the stop began"
  else
    [ -e "$unfinished" ] || fail "the service stopped during the checks; nothing was changed"
    backup
  fi
  stopped || guard_stop resume-before-swap
  census_clear cleared
  mv -T --no-copy "$STAGED" target/release/pe-service && sync -f target/release/pe-service || fail "swap failed" 22
  [ "$(hash target/release/pe-service)" = "$DESIRED" ] || fail "installed is not desired after the swap" 23
  say "swapped: installed=${DESIRED:0:12} (unit still disabled and stopped)"
fi
target/release/pe-service --verify-staged-identity "$REV" "$B3" >> "$here/deploy.log" 2>&1 || fail "installed identity check failed" 23

if active && [ "$(running_hash)" = "$DESIRED" ]; then
  if [ "$(systemctl show pe-service -p InvocationID 2>/dev/null)" = "$(grep '^InvocationID=' "$here/unit.preflight")" ]; then
    enabled || sudo -n systemctl enable pe-service >/dev/null 2>&1 || fail "the old service still runs, but it could not be enabled again" 27
    finish "this build was never stopped and keeps running"
  fi
  say "step 5: the desired unit already runs; accepting it only after the step-6 checks"
  [ -e "$here/recovery-required" ] || open_attempt "accepting the running invocation $(systemctl show pe-service -p InvocationID --value 2>/dev/null)"
  census_clear accept --allow "$(main_pid)"
  if ! enabled; then
    if ! sudo -n systemctl enable pe-service >/dev/null 2>&1; then
      l=""; exit_latch || l="; its status 78 or unreadable status could not be recorded"
      sudo -n systemctl disable pe-service >/dev/null 2>&1 && [ "$(systemctl is-enabled pe-service 2>/dev/null)" = disabled ] \
        && fail "enable of the running new unit failed; unit disabled again (it keeps running); recovery-required kept$l" 29
      fail "enable of the running new unit failed; the unit could NOT be confirmed disabled; recovery-required kept$l" 29
    fi
    say "re-enabled the running new unit after an interrupted activation"
  fi
else
  say "step 5: activation"
  stopped || guard_stop resume-before-start
  resolved
  policy_check prestart
  config_unchanged
  census_clear prestart
  date +%s.%N | publish start.t2 || fail "receipt start.t2 failed"
  open_attempt "starting the installed desired binary"
  trap 'l=""; exit_latch || l="; its status 78 or unreadable status could not be recorded"; if sudo -n systemctl disable pe-service >/dev/null 2>&1 && [ "$(systemctl is-enabled pe-service 2>/dev/null)" = disabled ]; then say "signal during activation: unit disabled again; recovery-required kept$l"; else say "signal during activation: the unit could NOT be confirmed disabled; recovery-required kept$l"; fi; exit 130' INT TERM HUP
  sudo -n systemctl enable pe-service >/dev/null 2>&1 || { undo_enable; fail "enable failed ($undone)" 27; }
  if ! sudo -n systemctl start pe-service >/dev/null 2>&1; then
    l=""; exit_latch || l="; its status 78 or unreadable status could not be recorded"
    sudo -n systemctl disable pe-service >/dev/null 2>&1 && [ "$(systemctl is-enabled pe-service 2>/dev/null)" = disabled ] \
      && fail "start failed; unit disabled again; recovery-required kept$l" 28
    fail "start failed; the unit could NOT be confirmed disabled; recovery-required kept$l" 28
  fi
  trap - INT TERM HUP
  [ -f "$here/stop.t0" ] && say "started $(echo "$(cat "$here/start.t2") - $(cat "$here/stop.t0")" | bc) s after the stop began"
fi

say "step 6: verify"
sleep 5
show > "$here/unit.after" || fail "unit read failed" 29
redact < "$here/unit.after" | tee -a "$here/deploy.log"
restarts=$(systemctl show pe-service -p NRestarts --value 2>/dev/null)
[[ "$restarts" =~ ^[0-9]+$ ]] || fail "restart counter unreadable" 29
npid=$(main_pid)
inv0=$(systemctl show pe-service -p InvocationID --value 2>/dev/null)
[ "$(running_hash)" = "$DESIRED" ] || fail "running is not desired" 29
[ "$(grep '^InvocationID=' "$here/unit.after")" != "$(grep '^InvocationID=' "$here/unit.preflight")" ] || fail "no new invocation" 29
enabled || fail "unit is not enabled" 29
policy_check after
census_clear after --allow "$npid"
( . "$here/generation_common.sh" && verify_installed_unit_owner ) >> "$here/deploy.log" 2>&1 && say owned \
  || fail "ownership proof failed" 32
config_unchanged
ok=""
for _ in $(seq 1 120); do
  [ "$(jq -r .revision "$STATUS" 2>/dev/null)" = "$REV" ] && { ok=1; break; }
  sleep 5
done
[ -n "$ok" ] || fail "status.json did not show the new revision within 10 min" 31
[ -f "$here/start.t2" ] && say "status.json shows the new revision $(echo "$(date +%s.%N) - $(cat "$here/start.t2")" | bc) s after start"
publication() { # $1 index: wait for a new status publication, keep it and its paired readiness response, check both
  local before after code
  before=$(stat -c %Y "$STATUS" 2>/dev/null) || return 1
  for _ in $(seq 1 60); do after=$(stat -c %Y "$STATUS" 2>/dev/null) || return 1; [ "$after" != "$before" ] && break; sleep 2; done
  [ "$after" != "$before" ] || return 1
  cp "$STATUS" "$here/status.pub$1.json" 2>/dev/null || return 1
  code=$(curl -s -m 10 -o "$here/ready.pub$1.json" -w '%{http_code}' localhost:8080/health/ready) || return 2
  [ "$code" = 200 ] && jq -e '.ready == true' "$here/ready.pub$1.json" >/dev/null || return 2
  jq -e --arg rev "$REV" '.revision == $rev and .applied_config_hash == .runtime_config.applied_hash
      and ([.tasks[] | select(.class == "critical" and .state != "running")] | length == 0)' "$here/status.pub$1.json" >/dev/null 2>&1 || return 3
  jq -e '(.source_health.ws_readers | length) == 3 and .source_health.ws_live_reader_count >= 2
      and .source_health.ws_sink_poisoned == false and .source_health.copy_admission_blocked == false' \
      "$here/status.pub$1.json" >/dev/null 2>&1 || return 4
}
src0=$(stat -c '%s %Y' "$SRC_LOG" 2>/dev/null); [ -n "$src0" ] || fail "source log unreadable" 33
reader_fail() { say "reader check failed: stopping the service; undoing the deployment is the operator's decision"; guard_stop reader-failure; fail "$1" 33; }
rows() { jq -c '[.source_health.ws_readers[].normalized_activity_rows_total]' "$here/status.pub$1.json"; }
# Two consecutive publications must pass with at least two readers advancing between them; allow up to 30
# publications for the readers to come up after boot. Readiness or reader failures (2, 4) are the reader class.
streak=0 last=0 i=0
while [ "$i" -lt 30 ]; do
  i=$((i + 1)); publication "$i"; last=$?
  if [ "$last" = 0 ]; then
    streak=$((streak + 1))
    if [ "$streak" -ge 2 ]; then
      advanced=$(jq -n --argjson a "$(rows $((i - 1)))" --argjson b "$(rows "$i")" \
        '[range(0; $a | length) | select($b[.] > $a[.])] | length') || fail "reader rows unreadable" 33
      [ "$advanced" -ge 2 ] && break
      last=4 streak=1
    fi
  else
    streak=0
  fi
done
if [ "$streak" -lt 2 ]; then # exhausted without a passing pair: a lone passing or reader-class result is a reader failure
  case "$last" in 0|2|4) reader_fail "no two consecutive publications established two live, advancing readers";; esac
  fail "status publications failed check $last" 33
fi
say "publications $((i - 1))-$i: readers' rows $(rows $((i - 1))) -> $(rows "$i") ($advanced advancing); reconnects $(jq -c '[.source_health.ws_readers[].consecutive_reconnects]' "$here/status.pub$i.json")"
src1=$(stat -c '%s %Y' "$SRC_LOG" 2>/dev/null); [ -n "$src1" ] || fail "source log unreadable" 33
[ "$src1" != "$src0" ] || fail "source log did not advance" 33
[ "$(systemctl show pe-service -p NRestarts --value 2>/dev/null)" = "$restarts" ] || fail "the unit restarted during verification" 34
since=$(cut -d. -f1 "$here/start.t2" 2>/dev/null) || since=$(date -d "$(systemctl show pe-service -p ExecMainStartTimestamp --value)" +%s)
journalctl -u pe-service --since "@$since" --no-pager -o cat > "$here/journal.boot.txt" 2> "$here/journal.boot.stderr" \
  || fail "journal read failed" 35
errors=$(grep -c -E '"level":"ERROR"| ERROR ' "$here/journal.boot.txt"); [ $? -le 1 ] || fail "journal scan failed" 35
say "journal error lines since start: $errors"
[ "$errors" = 0 ] || fail "the boot journal has $errors error lines: review $here/journal.boot.txt" 35
verified_clear
finish "the installed build runs and passed every check"
