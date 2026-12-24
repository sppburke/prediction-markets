#!/usr/bin/env bash
# Starts the website for systemd. release.sh changes the folder in the `cd` line; everything else stays.
set -a
export NVM_DIR="$HOME/.nvm"
. "$NVM_DIR/nvm.sh"
nvm use 24 >/dev/null
cd /home/sean/releases/<release>/site || exit 1
. ./.env.production
set +a
exec npm run start -- -H 127.0.0.1 -p 3001
