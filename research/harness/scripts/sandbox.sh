#!/usr/bin/env bash
# Kernel-enforced positive-allowlist isolation and host resource guardrails for offline research.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
MODE="quick"
STAGE="dev_train"
PACK=""
BATCH=""
TELEMETRY_PROFILE=""
HARD_MIN_DISK_GIB=255
REQUESTED_DISK_GIB="${PM_HARNESS_MIN_DISK_GIB:-255}"
MIN_DISK_GIB=$(( REQUESTED_DISK_GIB > HARD_MIN_DISK_GIB ? REQUESTED_DISK_GIB : HARD_MIN_DISK_GIB ))
MIN_MEM_GIB="${PM_HARNESS_MIN_MEM_GIB:-8}"
DATA_HUB="${PM_MARKET_DATA_HUB:-/mnt/data/market-data/local}"
HUB_VENV="${PM_MARKET_DATA_VENV:-/mnt/data/market-data/.venv}"
PAPERS_ROOT="${PM_ACADEMIC_PAPERS_ROOT:-/home/sean/git/academic-papers}"
LOCK_FILE="${PM_HARNESS_SWEEP_LOCK:-/tmp/pm-research-harness-sweep.lock}"

usage() {
  echo "Usage: $0 --mode=<quick|build|sweep|agent> --stage=<dev_train|private_exam|holdout> [--pack <pack>] [--batch <batch_id>] [--telemetry <profile.json>] -- <cmd...>" >&2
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
    --telemetry) TELEMETRY_PROFILE="${2:-}"; shift 2 ;;
    --telemetry=*) TELEMETRY_PROFILE="${1#*=}"; shift ;;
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
  sealed_holdout) STAGE="holdout" ;;
  *) usage ;;
esac

# Autonomous agent workers may NEVER execute private_exam or holdout stages.
if [[ "$MODE" == "agent" && "$STAGE" != "dev_train" ]]; then
  echo "FIREWALL BLOCK: --mode=agent is restricted strictly to --stage=dev_train (got $STAGE)" >&2
  exit 2
fi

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

# Positive allowlist mounts: NEVER bind `/ /` and NEVER probe/stat forbidden directories!
BWRAP_ARGS=(
  --unshare-net
  --unshare-pid
  --die-with-parent
  --clearenv
  --dev /dev
  --proc /proc
  --tmpfs /tmp
  --bind "$WORK_TMP" /tmp
)

ro_bind_if_exists() {
  local target="$1"
  if [[ -e "$target" ]]; then
    BWRAP_ARGS+=(--ro-bind "$target" "$target")
  fi
}

# Minimal OS runtime + Python environment (read-only)
for sysdir in /usr /bin /sbin /lib /lib64 /etc/alternatives /etc/ld.so.cache /etc/ld.so.conf /etc/ld.so.conf.d /etc/ssl /etc/ca-certificates /etc/hosts /etc/passwd /etc/group /usr/share/zoneinfo; do
  ro_bind_if_exists "$sysdir"
done
ro_bind_if_exists "$HUB_VENV"

# Read-only repository code and research configs (never .env or sibling worktrees)
BWRAP_ARGS+=(--ro-bind "$REPO_ROOT" "$REPO_ROOT")
if [[ -f "$REPO_ROOT/.env" ]]; then
  BWRAP_ARGS+=(--ro-bind /dev/null "$REPO_ROOT/.env")
fi

# Read-only academic-papers RAG database when present
if [[ -d "$PAPERS_ROOT/rag" ]]; then
  BWRAP_ARGS+=(--ro-bind "$PAPERS_ROOT/rag" "$PAPERS_ROOT/rag")
  BWRAP_ARGS+=(--setenv ACADEMIC_PAPERS_DB "$PAPERS_ROOT/rag/academic.db")
fi
if [[ -d "$PAPERS_ROOT/_tools" ]]; then
  BWRAP_ARGS+=(--ro-bind "$PAPERS_ROOT/_tools" "$PAPERS_ROOT/_tools")
fi

# Positive batch mount: expose ONLY the authorized stage directory & catalog (zero raw/clean/other-stage visibility!)
STAGE_FOLDER="$STAGE"
if [[ "$STAGE" == "holdout" ]]; then
  STAGE_FOLDER="sealed_holdout"
fi

BATCH_DIR=""
if [[ -n "$BATCH" ]]; then
  [[ "$BATCH" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || { echo "Invalid batch id: $BATCH" >&2; exit 2; }
  BATCHES_ROOT="$(readlink -f "$DATA_HUB/batches")"
  BATCH_DIR="$(readlink -f "$BATCHES_ROOT/$BATCH")"
  [[ -d "$BATCH_DIR" && "$BATCH_DIR" == "$BATCHES_ROOT/"* ]] || { echo "Batch directory invalid: $BATCH_DIR" >&2; exit 2; }
  STAGE_DIR="$BATCH_DIR/$STAGE_FOLDER"
  [[ -d "$STAGE_DIR" ]] || { echo "Authorized stage directory missing: $STAGE_DIR" >&2; exit 2; }
  BWRAP_ARGS+=(--ro-bind "$STAGE_DIR" "$STAGE_DIR")
  ro_bind_if_exists "$BATCH_DIR/${STAGE_FOLDER}.duckdb"
  ro_bind_if_exists "$BATCH_DIR/pmticks_${STAGE_FOLDER}"
fi

# Optional frozen outcome-blind telemetry profile mount (read-only)
TELEMETRY_MOUNT=""
if [[ -n "$TELEMETRY_PROFILE" ]]; then
  TELEMETRY_MOUNT="$(readlink -f "$TELEMETRY_PROFILE")"
  [[ -f "$TELEMETRY_MOUNT" ]] || { echo "Telemetry profile not found: $TELEMETRY_PROFILE" >&2; exit 2; }
  BWRAP_ARGS+=(--ro-bind "$TELEMETRY_MOUNT" "$TELEMETRY_MOUNT")
fi

# Grant write access ONLY to the nominated strategy pack when provided.
if [[ -n "$PACK" ]]; then
  [[ "$PACK" =~ ^[A-Za-z0-9_][A-Za-z0-9._-]*$ ]] || { echo "Invalid pack name: $PACK" >&2; exit 2; }
  PACKS_ROOT="$(readlink -f "$REPO_ROOT/research/packs")"
  PACK_DIR="$(readlink -f "$PACKS_ROOT/$PACK")"
  [[ -d "$PACK_DIR" && "$PACK_DIR" == "$PACKS_ROOT/"* ]] || { echo "Pack directory invalid: $PACK_DIR" >&2; exit 2; }
  BWRAP_ARGS+=(--bind "$PACK_DIR" "$PACK_DIR")
fi

# Explicit allowlisted runtime environment (never inherit host secrets or credentials).
BWRAP_ARGS+=(
  --setenv PATH "$HUB_VENV/bin:/usr/local/bin:/usr/bin:/bin"
  --setenv HOME /tmp
  --setenv TMPDIR /tmp
  --setenv TZ UTC
  --setenv PYTHONDONTWRITEBYTECODE 1
  --setenv OMP_NUM_THREADS 1
  --setenv OPENBLAS_NUM_THREADS 1
  --setenv MKL_NUM_THREADS 1
  --setenv PM_HARNESS_STAGE "$STAGE"
  --setenv PYTHONPATH "$REPO_ROOT/research/harness/src"
)
if [[ -n "$BATCH_DIR" ]]; then
  BWRAP_ARGS+=(--setenv PM_MARKET_DATA_BATCH "$BATCH_DIR")
fi
if [[ -n "$TELEMETRY_MOUNT" ]]; then
  BWRAP_ARGS+=(--setenv PM_EXECUTION_PHYSICS_PATH "$TELEMETRY_MOUNT")
fi

if ! command -v bwrap >/dev/null 2>&1; then
  echo "ERROR: bubblewrap (bwrap) is required for kernel-isolated research execution" >&2
  exit 2
fi

# Do NOT use `exec` so the EXIT trap always cleans up WORK_TMP cleanly!
if command -v systemd-run >/dev/null 2>&1 && systemd-run --user --scope --quiet true 2>/dev/null; then
  systemd-run --user --scope --quiet \
    -p "CPUQuota=400%" \
    -p "CPUWeight=10" \
    -p "MemoryHigh=6G" \
    -p "MemoryMax=8G" \
    -p "MemorySwapMax=0" \
    -p "RuntimeMaxSec=${WALL_SEC}" \
    nice -n 19 ionice -c 3 \
    bwrap "${BWRAP_ARGS[@]}" -- "$@"
else
  # Graceful fallback when user systemd bus is absent (e.g. headless container / nested subagent)
  # while preserving wall-clock timeout and nice scheduling.
  timeout --kill-after=10s "${WALL_SEC}s" \
    nice -n 19 \
    bwrap "${BWRAP_ARGS[@]}" -- "$@"
fi
