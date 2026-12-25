#!/usr/bin/env bash
# Kernel-enforced isolation and host resource guardrails for prediction-markets offline research.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
MODE="quick"
STAGE="dev_train"
PACK=""
BATCH=""
MIN_DISK_GIB="${PM_HARNESS_MIN_DISK_GIB:-255}"
MIN_MEM_GIB="${PM_HARNESS_MIN_MEM_GIB:-8}"
DATA_HUB="${PM_MARKET_DATA_HUB:-/mnt/data/market-data/local}"
LOCK_FILE="${PM_HARNESS_SWEEP_LOCK:-/tmp/pm-research-harness-sweep.lock}"

usage() {
  echo "Usage: $0 --mode=<quick|build|sweep|agent> --stage=<dev_train|private_exam|holdout> [--pack <pack>] [--batch <batch_id>] -- <cmd...>" >&2
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode=*) MODE="${1#*=}"; shift ;;
    --stage=*) STAGE="${1#*=}"; shift ;;
    --pack) PACK="${2:-}"; shift 2 ;;
    --pack=*) PACK="${1#*=}"; shift ;;
    --batch) BATCH="${2:-}"; shift 2 ;;
    --batch=*) BATCH="${1#*=}"; shift ;;
    --) shift; break ;;
    *) usage ;;
  esac
done
[[ $# -gt 0 ]] || usage

case "$MODE" in
  quick) WALL_SEC=30 ;;
  build) WALL_SEC=300 ;;
  agent) WALL_SEC=7200 ;;
  sweep) WALL_SEC=43200 ;;
  *) usage ;;
esac

case "$STAGE" in
  dev_train|private_exam|holdout) ;;
  *) usage ;;
esac

check_headroom() {
  if [[ -d /mnt/data ]]; then
    local free_kib free_gib
    free_kib=$(df -Pk /mnt/data | awk 'NR==2 {print $4}')
    free_gib=$((free_kib / 1024 / 1024))
    if (( free_gib < MIN_DISK_GIB )); then
      echo "DISK GUARD (exit 42): /mnt/data free=${free_gib} GiB < ${MIN_DISK_GIB} GiB" >&2
      exit 42
    fi
  fi
  local mem_kib mem_gib
  mem_kib=$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo 2>/dev/null || echo 0)
  mem_gib=$((mem_kib / 1024 / 1024))
  if (( mem_gib < MIN_MEM_GIB )); then
    echo "MEM GUARD (exit 46): MemAvailable=${mem_gib} GiB < ${MIN_MEM_GIB} GiB" >&2
    exit 46
  fi
}

# Serialize heavy sweeps via host flock before checking headroom.
if [[ "$MODE" == "sweep" ]]; then
  exec 9>"$LOCK_FILE"
  flock 9
fi
check_headroom

WORK_TMP="$(mktemp -d "${TMPDIR:-/tmp}/pm-harness-XXXXXX")"
trap 'rm -rf "$WORK_TMP"' EXIT

BWRAP_ARGS=(
  --ro-bind / /
  --dev /dev
  --proc /proc
  --bind "$WORK_TMP" /tmp
  --unshare-net
  --unshare-pid
  --die-with-parent
)

# Resolve symlinks so bwrap masks the real underlying directory (blocks both symlink and direct paths).
mask_dir() {
  local target="$1"
  if [[ -d "$target" ]]; then
    local real
    real="$(readlink -f "$target")"
    BWRAP_ARGS+=(--tmpfs "$real")
  fi
}

mask_file() {
  local target="$1"
  if [[ -f "$target" ]]; then
    local real
    real="$(readlink -f "$target")"
    BWRAP_ARGS+=(--ro-bind /dev/null "$real")
  fi
}

# Always conceal credentials, SSH keys, cloud tokens, and vendor env files inside sandboxes.
mask_dir "$HOME/.ssh"
mask_dir "$HOME/.config/rclone"
mask_dir "$HOME/.config/gh"
mask_dir "$HOME/.config/aws"
mask_dir "$HOME/.aws"
mask_dir "$HOME/.config/prediction-markets"
mask_dir "$HOME/.config/kalshi"
mask_file "$HOME/.netrc"
mask_file "$REPO_ROOT/.env"
mask_file "/mnt/data/market-data/.env"
mask_file "/mnt/data/market-data/.env.vendors"

# Enforce stage-specific kernel masks on Layer-1 raw, Layer-2 clean/, and Layer-3 batches/.
shopt -s nullglob
if [[ "$STAGE" == "dev_train" || "$STAGE" == "private_exam" ]]; then
  mask_dir "$DATA_HUB/prediction-markets/tickfoundry-kalshi"
  mask_dir "$DATA_HUB/prediction-markets/native-live"
  for d in \
    "$DATA_HUB"/clean/prediction-markets/tickfoundry-* \
    "$DATA_HUB"/clean/prediction-markets/native-* \
    "$DATA_HUB"/clean/*/*/date=2026-12-1[89] \
    "$DATA_HUB"/clean/*/*/date=2026-12-[23]* \
    "$DATA_HUB"/clean/*/*/date=2027-*; do
    [[ -d "$d" ]] && mask_dir "$d"
  done
  for d in "$DATA_HUB"/batches/*/*holdout*; do
    [[ -d "$d" ]] && mask_dir "$d"
    [[ -f "$d" ]] && mask_file "$d"
  done
fi
if [[ "$STAGE" == "dev_train" ]]; then
  mask_dir "$DATA_HUB/crypto/binance-1m/oos_2026_dev"
  mask_dir "$DATA_HUB/crypto/binance-1m/futures_oos_2026_dev"
  for d in \
    "$DATA_HUB"/clean/crypto/binance-1m/oos_2026_dev* \
    "$DATA_HUB"/clean/crypto/binance-1m/futures_oos_2026_dev* \
    "$DATA_HUB"/clean/*/*/date=2026-12-*; do
    [[ -d "$d" ]] && mask_dir "$d"
  done
  for d in "$DATA_HUB"/batches/*/*private_exam*; do
    [[ -d "$d" ]] && mask_dir "$d"
    [[ -f "$d" ]] && mask_file "$d"
  done
fi
shopt -u nullglob

# Grant write access ONLY to the nominated strategy pack when provided.
if [[ -n "$PACK" ]]; then
  [[ "$PACK" =~ ^[A-Za-z0-9_][A-Za-z0-9._-]*$ ]] || { echo "Invalid pack name: $PACK" >&2; exit 2; }
  PACKS_ROOT="$(readlink -f "$REPO_ROOT/research/packs")"
  PACK_DIR="$(readlink -f "$PACKS_ROOT/$PACK")"
  [[ -d "$PACK_DIR" && "$PACK_DIR" == "$PACKS_ROOT/"* ]] || { echo "Pack directory invalid: $PACK_DIR" >&2; exit 2; }
  BWRAP_ARGS+=(--bind "$PACK_DIR" "$PACK_DIR")
fi

ENV_ARGS=(
  env
  PYTHONDONTWRITEBYTECODE=1
  OMP_NUM_THREADS=1
  OPENBLAS_NUM_THREADS=1
  TMPDIR=/tmp
  PM_HARNESS_STAGE="$STAGE"
  PYTHONPATH="$REPO_ROOT/research/harness/src"
)

if [[ -n "$BATCH" ]]; then
  [[ "$BATCH" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || { echo "Invalid batch id: $BATCH" >&2; exit 2; }
  BATCHES_ROOT="$(readlink -f "$DATA_HUB/batches")"
  BATCH_DIR="$(readlink -f "$BATCHES_ROOT/$BATCH")"
  [[ -d "$BATCH_DIR" && "$BATCH_DIR" == "$BATCHES_ROOT/"* ]] || { echo "Batch directory invalid: $BATCH_DIR" >&2; exit 2; }
  ENV_ARGS+=(PM_MARKET_DATA_BATCH="$BATCH_DIR")
fi

if command -v bwrap >/dev/null 2>&1 && command -v systemd-run >/dev/null 2>&1; then
  exec systemd-run --user --scope --quiet \
    -p "CPUQuota=400%" \
    -p "CPUWeight=10" \
    -p "MemoryHigh=6G" \
    -p "MemoryMax=8G" \
    -p "MemorySwapMax=0" \
    -p "RuntimeMaxSec=${WALL_SEC}" \
    nice -n 19 ionice -c 3 \
    bwrap "${BWRAP_ARGS[@]}" -- "${ENV_ARGS[@]}" "$@"
elif command -v bwrap >/dev/null 2>&1; then
  exec nice -n 19 bwrap "${BWRAP_ARGS[@]}" -- "${ENV_ARGS[@]}" "$@"
else
  echo "ERROR: bubblewrap (bwrap) is required for kernel-isolated research execution" >&2
  exit 2
fi
