"""Shared disk-guarded, bounded-buffer atomic ZSTD Parquet sink and mode-0600 env loader."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import os
from pathlib import Path
import shutil
import time
from typing import Any, Callable, Sequence

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
    HAS_PYARROW = True
except ImportError:  # pragma: no cover - vanilla CI environment without pyarrow
    pa = None
    pq = None
    HAS_PYARROW = False

DEFAULT_MIN_FREE_GIB = 255
DEFAULT_MIN_MEM_GIB = 8
DEFAULT_ENV_PATH = Path.home() / ".config/prediction-markets/recorders.env"
MICRO_SCALE = Decimal("1000000")


class DiskGuardError(RuntimeError):
    """Raised when free disk space drops below the hard safety floor (exit code 42)."""
    exit_code = 42


class MemGuardError(RuntimeError):
    """Raised when host MemAvailable drops below the safety floor (exit code 46)."""
    exit_code = 46


def to_micros(val: str | int | Decimal | None) -> int:
    """Convert exact decimal string/int to signed integer micro-units (1e-6); 0 if blank."""
    if val is None or val == "":
        return 0
    if isinstance(val, int) and not isinstance(val, bool):
        return val * 1_000_000
    try:
        return int((Decimal(str(val).strip()) * MICRO_SCALE).to_integral_value())
    except (InvalidOperation, ValueError):
        return 0


def to_float(val: Any) -> float:
    if val is None or val == "":
        return float("nan")
    try:
        return float(val)
    except (TypeError, ValueError):
        return float("nan")


def read_mem_available_gib(meminfo_path: Path = Path("/proc/meminfo")) -> float:
    if not meminfo_path.is_file():
        return 999.0
    for line in meminfo_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith("MemAvailable:"):
            parts = line.split()
            if len(parts) >= 2:
                return int(parts[1]) / (1024.0 * 1024.0)
    return 999.0


def check_host_headroom(
    disk_path: str | Path = "/mnt/data",
    *,
    min_free_gib: int = DEFAULT_MIN_FREE_GIB,
    min_mem_gib: int = DEFAULT_MIN_MEM_GIB,
    disk_usage_fn: Callable[[str | Path], Any] = shutil.disk_usage,
    mem_avail_fn: Callable[[], float] = read_mem_available_gib,
) -> tuple[float, float]:
    """Fail-closed guard enforcing free disk >= 255 GiB and MemAvailable >= 8 GiB."""
    probe = Path(disk_path)
    if not probe.exists():
        probe = probe.parent if probe.parent.exists() else Path("/")
    free_gib = disk_usage_fn(probe).free / float(1024**3)
    if free_gib < min_free_gib:
        raise DiskGuardError(f"DISK GUARD (exit 42): {probe} free={free_gib:.1f} GiB < {min_free_gib} GiB")
    mem_gib = mem_avail_fn()
    if mem_gib < min_mem_gib:
        raise MemGuardError(f"MEM GUARD (exit 46): MemAvailable={mem_gib:.1f} GiB < {min_mem_gib} GiB")
    return free_gib, mem_gib


def load_env_0600(path: str | Path = DEFAULT_ENV_PATH) -> dict[str, str]:
    """Load KEY=VALUE credentials strictly from an owner-only (mode 0600) file."""
    p = Path(path).expanduser()
    if not p.is_file():
        raise FileNotFoundError(f"Credential file missing: {p}")
    st = p.stat()
    if st.st_mode & 0o077:
        raise PermissionError(f"Credential file must be mode 0600 (got {oct(st.st_mode & 0o777)}): {p}")
    out: dict[str, str] = {}
    for line in p.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if s and not s.startswith("#") and "=" in s:
            k, v = s.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


def _arrow_schema(schema_spec: Sequence[tuple[str, str]]):
    if not HAS_PYARROW:
        raise RuntimeError("pyarrow is required to write Parquet files")
    type_map = {
        "int64": pa.int64(),
        "float64": pa.float64(),
        "string": pa.string(),
        "bool": pa.bool_(),
    }
    return pa.schema([(name, type_map[kind]) for name, kind in schema_spec])


class ParquetTableSink:
    """Bounded in-memory buffer that flushes atomic ZSTD Parquet partitions under disk/RAM guards."""

    def __init__(
        self,
        root_dir: str | Path,
        dataset: str,
        schema_spec: Sequence[tuple[str, str]],
        *,
        flush_rows: int = 50_000,
        flush_secs: float = 60.0,
        disk_guard_path: str | Path = "/mnt/data",
        min_free_gib: int = DEFAULT_MIN_FREE_GIB,
        min_mem_gib: int = DEFAULT_MIN_MEM_GIB,
        default_date_tag: str | None = None,
    ) -> None:
        self.root_dir = Path(root_dir)
        self.dataset = dataset
        self.schema_spec = tuple(schema_spec)
        self.flush_rows = max(1, int(flush_rows))
        self.flush_secs = max(1.0, float(flush_secs))
        self.disk_guard_path = disk_guard_path
        self.min_free_gib = min_free_gib
        self.min_mem_gib = min_mem_gib
        self.default_date_tag = default_date_tag
        self._rows: list[tuple[Any, ...]] = []
        self._last_flush = time.monotonic()
        self._seq = 0
        self.total_written_rows = 0
        self.total_files = 0
        self._pa_schema = _arrow_schema(self.schema_spec) if HAS_PYARROW else None

    def append(self, row: tuple[Any, ...]) -> Path | None:
        self._rows.append(row)
        if len(self._rows) >= self.flush_rows or (time.monotonic() - self._last_flush) >= self.flush_secs:
            return self.flush()
        return None

    def extend(self, rows: Sequence[tuple[Any, ...]]) -> Path | None:
        if not rows:
            return None
        self._rows.extend(rows)
        if len(self._rows) >= self.flush_rows or (time.monotonic() - self._last_flush) >= self.flush_secs:
            return self.flush()
        return None

    def maybe_flush(self) -> Path | None:
        if self._rows and (time.monotonic() - self._last_flush) >= self.flush_secs:
            return self.flush()
        return None

    def flush(self, *, date_tag: str | None = None) -> Path | None:
        if not self._rows:
            self._last_flush = time.monotonic()
            return None
        if not HAS_PYARROW or self._pa_schema is None:
            raise RuntimeError("pyarrow is required to flush ZSTD Parquet files")
        check_host_headroom(
            self.disk_guard_path,
            min_free_gib=self.min_free_gib,
            min_mem_gib=self.min_mem_gib,
        )
        now = datetime.now(timezone.utc)
        day = date_tag or self.default_date_tag or now.strftime("%Y-%m-%d")
        out_dir = self.root_dir / self.dataset / day
        out_dir.mkdir(parents=True, exist_ok=True)
        fname = f"{self.dataset}_{now.strftime('%H%M%S')}_{os.getpid()}_{self._seq:05d}.parquet"
        dest = out_dir / fname
        tmp = out_dir / f".{fname}.tmp"
        cols = {
            field.name: pa.array([r[idx] for r in self._rows], type=field.type)
            for idx, field in enumerate(self._pa_schema)
        }
        pq.write_table(pa.table(cols, schema=self._pa_schema), tmp, compression="zstd")
        os.replace(tmp, dest)
        n = len(self._rows)
        self._rows.clear()
        self._seq += 1
        self._last_flush = time.monotonic()
        self.total_written_rows += n
        self.total_files += 1
        return dest
