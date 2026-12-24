#!/usr/bin/env bash
# Deploys the website of a commit on main to the trading server:
#   bash site/deploy/release.sh <commit> [--back]
# Builds it in a folder of its own while the running release keeps serving, points the launcher at it, restarts pe-site
# and checks that this release answers. If it does not, the one that answered last is started again, as it was built. Run it
# again after an interruption. --back allows a commit that does not contain the installed one, to go back.
set -euo pipefail
: "${1:?usage: release.sh <commit on main> [--back]}"
[[ $# -le 2 && "${2-}" =~ ^(--back)?$ ]] || { echo "one option at most, --back" >&2; exit 2; }
cd "$(dirname "$0")/../.."
git fetch --quiet origin main
commit=$(git rev-parse --verify --quiet "$1^{commit}") || { echo "unknown commit: $1" >&2; exit 1; }
git merge-base --is-ancestor "$commit" FETCH_HEAD || { echo "$commit is not on main" >&2; exit 1; }
release=/home/sean/releases/pe-site-${commit:0:12}
on_server() { ssh -i "$HOME/.ssh/id_personal" -o BatchMode=yes -o ConnectTimeout=12 sean@82.22.32.225 "$@"; }

found=$(on_server "sed -nE 's#^cd (/home/sean/releases/[^ /]+/site) .*#\1#p' /home/sean/pe-site-run.sh") # what the launcher names
installed=$(grep -oP '[0-9a-f]{12}(?=/site$)' <<< "$found") || { echo "$found does not say which commit it is" >&2; exit 1; }
[[ "${2-}" == --back ]] || git merge-base --is-ancestor "$installed" "$commit" ||
  { echo "the website has $installed, which ${commit:0:12} does not contain; --back installs it anyway" >&2; exit 1; }

lock='exec 9> /home/sean/pe-site-deploy.lock; flock -n 9 || { echo "another website deployment is running" >&2; exit 1; }'
on_server "$lock; [ -e '$release/.complete' ] || { mkdir -p '$release' && tar x -C '$release' && touch '$release/.complete'; }" \
  < <(git archive "$commit" site)
on_server bash -s -- "$release/site" "$found" <<'REMOTE'
set -euo pipefail
new=$1 launcher=/home/sean/pe-site-run.sh
last=/home/sean/pe-site-last-good # names the release that answered last, the one to go back to
exec 9> /home/sean/pe-site-deploy.lock
flock -n 9 || { echo "another website deployment is running" >&2; exit 1; }
named() { sed -nE 's#^cd (/home/sean/releases/[^ /]+/site) .*#\1#p' "$launcher"; }
[[ "$(named)" == "$2" ]] || { echo "another deployment has changed the website since this one began; run this again" >&2; exit 1; }
running() { readlink "/proc/$(systemctl show pe-site -p MainPID --value)/cwd"; }
answers() { # a visitor who is not signed in is sent to the login page
  [[ "$(running)" == "$1" && "$(curl -s -o /dev/null -w '%{http_code}' -m 5 http://127.0.0.1:3001/)" == 307 ]] \
    && echo "$1" > "$last.new" && mv -T "$last.new" "$last"
}
name() { # makes $1 the release that the launcher starts
  sed -E "s#^cd /home/sean/releases/[^ /]+/site #cd $1 #" "$launcher" > "$launcher.new" \
    && grep -q "^cd $1 " "$launcher.new" && chmod 0755 "$launcher.new" && mv -T "$launcher.new" "$launcher"
}
switch_to() {
  name "$1" && sudo -n /usr/bin/systemctl restart pe-site || return 1
  for _ in $(seq 1 60); do
    answers "$1" && return 0
    sleep 1
  done
  return 1
}
if answers "$new"; then
  name "$new"
  echo "$new is already serving"
  exit 0
fi
serving=$(running 2> /dev/null) && answers "$serving" || echo "no release answers at the moment"
old=$(cat "$last" 2> /dev/null) || old=$(named)
[[ "$new" == "$old" ]] || cp -p "$old/.env.production" "$new/.env.production"
settings=$(sha256sum < "$new/.env.production")
if [[ "$(cat "$new/.built" 2> /dev/null)" != "$settings" ]]; then # not built yet, or with other settings
  rm -f "$new/.built"
  export NVM_DIR="$HOME/.nvm"
  . "$NVM_DIR/nvm.sh"
  nvm use 24 > /dev/null
  (cd "$new" && npm ci --no-audit --no-fund && set -a && . ./.env.production && set +a && npm run build)
  echo "$settings" > "$new/.built"
fi
if switch_to "$new"; then
  echo "serving $new (before: $old)"
elif [[ "$old" != "$new" ]] && { switch_to "$old" || answers "$old"; }; then
  echo "the new release did not answer; $old serves" >&2
  exit 1
else
  echo "THE WEBSITE IS DOWN: neither $new nor $old answers" >&2
  exit 1
fi
REMOTE
