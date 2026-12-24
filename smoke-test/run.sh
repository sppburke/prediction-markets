#!/usr/bin/env bash
# Runs a 30-minute paper-mode smoke test against live Polygon + Polymarket data.
#
# Usage (from repo root):
#   bash smoke-test/run.sh
#
# Requirements:
#   - Repository-root .env with PE_SUPABASE_URL and credentials for the required initial
#     service_config read. Authoritative mode also requires PE_SUPABASE_SECRET_KEY.
#   - Binary already built: cargo build --release -p pe-service
#
# The process runs for 30 minutes, then SIGINT is sent automatically.
# Logs land in smoke-test/service.log (JSONL) and smoke-test/paper.log (binary).

set -euo pipefail
cd "$(dirname "$0")/.."

if [[ ! -f .env ]]; then
    echo "ERROR: .env not found. Create it with PE_POLYGON_HTTP_URL and PE_POLYGON_WS_URL."
    exit 1
fi

if [[ ! -f target/release/pe-service ]]; then
    echo "ERROR: binary not found. Run: cargo build --release -p pe-service"
    exit 1
fi

set -a
source .env
set +a

echo "Starting pe-service smoke test (30 min)..."
echo "Logs: smoke-test/service.log"
echo "Press Ctrl-C to stop early."

timeout --signal=INT 1800 ./target/release/pe-service smoke-test/service.toml 2> >(tee smoke-test/service.log >&2) || {
    code=$?
    # exit code 124 = timeout (expected); 130 = SIGINT (user Ctrl-C); 0 = clean exit
    if [[ $code -eq 124 || $code -eq 130 || $code -eq 0 ]]; then
        echo "pe-service stopped (exit $code — expected)."
    else
        echo "pe-service exited with unexpected code $code."
        exit $code
    fi
}

echo ""
echo "=== Smoke-test summary ==="
echo "JSONL log: smoke-test/service.log"
echo "Binary log: smoke-test/paper.log"

if [[ -f smoke-test/service.log ]]; then
    echo ""
    echo "--- Last 20 log lines ---"
    tail -20 smoke-test/service.log
    echo ""
    echo "--- Event counts ---"
    jq -r '.msg // .message // "unknown"' smoke-test/service.log 2>/dev/null | sort | uniq -c | sort -rn | head -20 || \
        grep -o '"msg":"[^"]*"' smoke-test/service.log | sort | uniq -c | sort -rn | head -20 || true
fi
