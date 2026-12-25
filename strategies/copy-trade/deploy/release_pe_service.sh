#!/usr/bin/env bash
# Deploys a release build of pe-service to the trading server. From a clean checkout of main:
#   cargo build --release -p pe-service
#   bash strategies/copy-trade/deploy/release_pe_service.sh "$CARGO_TARGET_DIR/release/pe-service" [--check | --back]
# Every launch gets a folder of its own on the server for the build, the scripts, the log and the receipts. There
# deploy_pe_service.sh runs detached, while this script follows its log. After an interruption or a failure, launch again,
# the same build or another: the server script goes on from the state it finds.
#   --check  ends before the running service is touched
#   --back   allows a build that does not contain the installed one: to go back, or to undo a deployment that failed
set -euo pipefail
binary=$(realpath "${1:?usage: release_pe_service.sh <release build of pe-service> [--check | --back]}")
option=${2-}
[[ $# -le 2 && "$option" =~ ^(--check|--back)?$ ]] || { echo "one option at most, --check or --back" >&2; exit 2; }
cd "$(dirname "$0")/../../.."
server=sean@82.22.32.225
ssh_options=(-i "$HOME/.ssh/id_personal" -o BatchMode=yes -o ConnectTimeout=12)
on_server() { ssh "${ssh_options[@]}" "$server" bash -s -- "$@"; }
on_main() { git merge-base --is-ancestor "$1" FETCH_HEAD || { echo "$1 is not on main" >&2; exit 1; }; }

[[ -z "$(git status --porcelain --untracked-files=normal)" ]] || { echo "the checkout has uncommitted changes" >&2; exit 1; }
git fetch --quiet origin main
on_main HEAD
identity=' revision=([0-9a-f]{40}) .* artifact_blake3=([0-9a-f]{64})'
[[ "$("$binary" --verify-staged-identity)" =~ $identity ]] || { echo "$binary does not say which build it is" >&2; exit 1; }
revision=${BASH_REMATCH[1]} blake3=${BASH_REMATCH[2]}
on_main "$revision"
# Under the deploy lock: a running deployment would take this second copy of the program for a foreign one.
[[ "$(on_server <<< 'flock -n /home/sean/.pe-deploy.lock /home/sean/prediction-markets/target/release/pe-service --verify-staged-identity')" =~ $identity ]] ||
  { echo "another deployment is running, or the installed build does not say which it is" >&2; exit 1; }
installed=${BASH_REMATCH[1]} found=${BASH_REMATCH[2]}
[[ -n "$option" ]] || git merge-base --is-ancestor "$installed" "$revision" ||
  { echo "the server has $installed, which $revision does not contain; --back installs it anyway" >&2; exit 1; }

folder=/home/sean/pe-deploy/$(date -u +%Y%m%dT%H%M%SZ)-${revision:0:12}
scripts=(deploy_pe_service.sh pe_service_census.sh generation_common.sh)
on_server "$folder" <<< 'mkdir -p -m 0700 /home/sean/pe-deploy && mkdir -m 0700 "$1"'
scp -q "${ssh_options[@]}" "$binary" "$server:$folder/pe-service"
(cd strategies/copy-trade/deploy && scp -q "${ssh_options[@]}" "${scripts[@]}" "$server:$folder/")
{ (cd strategies/copy-trade/deploy && sha256sum "${scripts[@]}"); echo "$(sha256sum < "$binary" | cut -d' ' -f1)  pe-service"; } |
  ssh "${ssh_options[@]}" "$server" "cat > $folder/SHA256SUMS && cd $folder && sha256sum --quiet -c SHA256SUMS"
echo "log on the server: $folder/log"
on_server "$folder" "$revision" "$blake3" "$found" "${option#--back}" <<'REMOTE'
setsid nohup bash -c 'log=$1/log; shift; bash "$@" > "$log" 2>&1; echo "EXIT=$?" >> "$log"' \
  _ "$1" "$1/deploy_pe_service.sh" "$2" "$3" "$4" ${5:+"$5"} < /dev/null > /dev/null 2>&1 &
REMOTE

line=1
while true; do
  sleep 5
  text=$(on_server "$folder" "$line" <<'REMOTE'
pgrep -f "^bash $1/deploy_pe_service[.]sh" > /dev/null && running=yes
tail -n "+$2" "$1/log"
[[ -n "${running-}" ]] || grep -q '^EXIT=' "$1/log" || echo "EXIT=1 (it ended without a result: check pe-service now)"
REMOTE
  ) || { echo "(server not reachable, trying again)"; continue; }
  [[ -n "$text" ]] || continue
  printf '%s\n' "$text"
  line=$((line + $(wc -l <<< "$text")))
  if [[ "$text" == *EXIT=* ]]; then
    code=${text##*EXIT=}
    exit "${code%% *}"
  fi
done
