"""Content-addressed immutable evidence envelopes and hash-chained append-only trial ledgers."""
from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import struct
import tempfile
from typing import Any

ENVELOPE_SCHEMA = "pm-research-evidence/v1"
OBJECT_ID_DOMAIN = b"prediction-markets/pm-research-evidence/object-id/v1"
GENESIS_PREV = "0" * 64


def _assert_finite(obj: Any) -> None:
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValueError(f"Non-finite float not allowed in canonical JSON: {obj!r}")
    elif isinstance(obj, dict):
        for k, v in obj.items():
            if not isinstance(k, str):
                raise TypeError(f"JSON keys must be strings, got {type(k).__name__}")
            _assert_finite(v)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            _assert_finite(item)


def canonical_json_bytes(obj: Any) -> bytes:
    """Compact, sorted-key, UTF-8, finite JSON bytes with no trailing newline."""
    _assert_finite(obj)
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def _length_prefixed_sha256(*parts: bytes) -> str:
    h = hashlib.sha256()
    for part in parts:
        h.update(struct.pack(">Q", len(part)))
        h.update(part)
    return h.hexdigest()


@dataclass(frozen=True)
class ArtifactRef:
    path: str
    bytes: int
    sha256: str

    def resolve_safe(self, root: Path) -> Path:
        if not self.path or self.path.startswith("/") or "\\" in self.path:
            raise ValueError(f"Artifact path must be POSIX relative: {self.path!r}")
        rel = Path(self.path)
        if ".." in rel.parts or "." in rel.parts:
            raise ValueError(f"Artifact path must be normalized without dot segments: {self.path!r}")
        root_real = root.resolve(strict=True)
        cur = root_real
        for part in rel.parts:
            cur = cur / part
            if cur.is_symlink():
                raise ValueError(f"Symlink component rejected in artifact path: {self.path!r}")
        if not cur.is_file():
            raise FileNotFoundError(f"Artifact file missing: {cur}")
        resolved = cur.resolve(strict=True)
        if not resolved.is_relative_to(root_real):
            raise ValueError(f"Artifact path escapes root: {self.path!r}")
        return resolved

    def verify(self, root: Path) -> bytes:
        target = self.resolve_safe(root)
        raw = target.read_bytes()
        if len(raw) != self.bytes:
            raise ValueError(f"Artifact size mismatch for {self.path}: expected {self.bytes}, got {len(raw)}")
        digest = hashlib.sha256(raw).hexdigest()
        if digest != self.sha256.lower():
            raise ValueError(f"Artifact SHA-256 mismatch for {self.path}: expected {self.sha256}, got {digest}")
        return raw

    @classmethod
    def from_file(cls, root: Path, rel_path: str) -> "ArtifactRef":
        probe = cls(path=rel_path, bytes=0, sha256=GENESIS_PREV)
        target = probe.resolve_safe(root)
        raw = target.read_bytes()
        return cls(path=rel_path, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())

    def to_dict(self) -> dict[str, Any]:
        return {"path": self.path, "bytes": self.bytes, "sha256": self.sha256}


@dataclass(frozen=True)
class EvidenceEnvelope:
    kind: str
    payload: dict[str, Any]
    artifacts: tuple[ArtifactRef, ...] = ()
    dependencies: tuple[str, ...] = ()
    schema: str = ENVELOPE_SCHEMA
    object_id: str = ""

    def __post_init__(self) -> None:
        if self.schema != ENVELOPE_SCHEMA:
            raise ValueError(f"Unsupported schema: {self.schema!r}")
        if not self.kind or not isinstance(self.kind, str):
            raise ValueError("Envelope kind must be a non-empty string")
        for dep in self.dependencies:
            if len(dep) != 64 or any(c not in "0123456789abcdef" for c in dep):
                raise ValueError(f"Invalid dependency object_id: {dep!r}")
        expected_id = self.compute_object_id()
        if not self.object_id:
            object.__setattr__(self, "object_id", expected_id)
        elif self.object_id != expected_id:
            raise ValueError(f"Envelope object_id mismatch: expected {expected_id}, got {self.object_id}")

    def _identity_dict(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "kind": self.kind,
            "payload": self.payload,
            "artifacts": [a.to_dict() for a in self.artifacts],
            "dependencies": list(self.dependencies),
        }

    def compute_object_id(self) -> str:
        return _length_prefixed_sha256(OBJECT_ID_DOMAIN, canonical_json_bytes(self._identity_dict()))

    def to_bytes(self) -> bytes:
        full = {"object_id": self.object_id, **self._identity_dict()}
        return canonical_json_bytes(full)

    @classmethod
    def from_bytes(cls, raw: bytes) -> "EvidenceEnvelope":
        def _reject_dupes(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
            out: dict[str, Any] = {}
            for k, v in pairs:
                if k in out:
                    raise ValueError(f"Duplicate JSON key: {k!r}")
                out[k] = v
            return out

        data = json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_dupes)
        required = {"schema", "object_id", "kind", "payload", "artifacts", "dependencies"}
        if set(data.keys()) != required:
            raise ValueError(f"Envelope keys mismatch: {sorted(data.keys())}")
        artifacts = tuple(ArtifactRef(**a) for a in data["artifacts"])
        env = cls(
            schema=data["schema"],
            object_id=data["object_id"],
            kind=data["kind"],
            payload=data["payload"],
            artifacts=artifacts,
            dependencies=tuple(data["dependencies"]),
        )
        if env.to_bytes() != raw:
            raise ValueError("Envelope file is not in canonical JSON byte form")
        return env


def publish_envelope(store_dir: Path, envelope: EvidenceEnvelope, *, require_new: bool = False) -> Path:
    """Atomically install an immutable mode-0444 evidence envelope."""
    if not store_dir.is_dir() or store_dir.is_symlink():
        raise ValueError(f"Evidence store directory must be an existing physical directory: {store_dir}")
    dest = store_dir / f"{envelope.object_id}.json"
    raw = envelope.to_bytes()
    if dest.exists():
        if require_new:
            raise FileExistsError(f"Evidence object already exists (require_new=True): {dest}")
        if dest.read_bytes() != raw:
            raise ValueError(f"Existing evidence object differs from envelope bytes: {dest}")
        EvidenceEnvelope.from_bytes(dest.read_bytes())
        return dest

    fd, tmp_name = tempfile.mkstemp(prefix=".env_", suffix=".tmp", dir=store_dir)
    tmp_path = Path(tmp_name)
    try:
        os.write(fd, raw)
        os.fsync(fd)
        os.close(fd)
        os.chmod(tmp_path, 0o444)
        # Hard-link + unlink provides atomic no-replace install on POSIX.
        try:
            os.link(tmp_path, dest)
        except FileExistsError:
            if require_new or dest.read_bytes() != raw:
                raise
        finally:
            tmp_path.unlink(missing_ok=True)
        dir_fd = os.open(store_dir, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return dest


def verify_store(store_dir: Path, artifact_root: Path) -> int:
    """Verify every envelope in store_dir, its artifacts, and its dependency ancestry."""
    if not store_dir.is_dir():
        raise FileNotFoundError(f"Evidence store missing: {store_dir}")
    entries = sorted(p for p in store_dir.iterdir())
    loaded: dict[str, EvidenceEnvelope] = {}
    for entry in entries:
        if entry.is_symlink() or not entry.is_file() or entry.suffix != ".json":
            raise ValueError(f"Unexpected entry in evidence store: {entry.name}")
        env = EvidenceEnvelope.from_bytes(entry.read_bytes())
        if entry.stem != env.object_id:
            raise ValueError(f"Filename {entry.name} does not match object_id {env.object_id}")
        for art in env.artifacts:
            art.verify(artifact_root)
        loaded[env.object_id] = env
    for env in loaded.values():
        for dep in env.dependencies:
            if dep not in loaded:
                raise ValueError(f"Envelope {env.object_id} references missing dependency {dep}")
    return len(loaded)


class TrialLedger:
    """File-locked, SHA-256 hash-chained append-only trial ledger."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def _lock_path(self) -> Path:
        return self.path.with_suffix(self.path.suffix + ".lock")

    def _read_records_unlocked(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        lines = [ln for ln in self.path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        return [json.loads(ln) for ln in lines]

    @staticmethod
    def _record_hash(record_without_hash: dict[str, Any]) -> str:
        return hashlib.sha256(canonical_json_bytes(record_without_hash)).hexdigest()

    def _append_unlocked(self, recs: list[dict[str, Any]], event: str, payload: dict[str, Any]) -> dict[str, Any]:
        prev = recs[-1]["record_hash"] if recs else GENESIS_PREV
        body = {
            "seq": len(recs) + 1,
            "ts_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "event": event,
            "prev_hash": prev,
            "payload": payload,
        }
        rec = {**body, "record_hash": self._record_hash(body)}
        with self.path.open("a", encoding="utf-8") as out:
            out.write(canonical_json_bytes(rec).decode("utf-8") + "\n")
            out.flush()
            os.fsync(out.fileno())
        return rec

    def locked_append(self, event: str, payload: dict[str, Any], *, validate: Any = None) -> dict[str, Any]:
        """Atomically read, validate against current records, and append under an exclusive flock."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_file = self._lock_path()
        with lock_file.open("a+", encoding="utf-8") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                recs = self._read_records_unlocked()
                if validate is not None:
                    validate(recs)
                return self._append_unlocked(recs, event, payload)
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def append(self, event: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self.locked_append(event, payload)

    def read_all(self) -> list[dict[str, Any]]:
        return self._read_records_unlocked()

    def verify_chain(self) -> tuple[bool, str]:
        recs = self._read_records_unlocked()
        prev = GENESIS_PREV
        for idx, rec in enumerate(recs, start=1):
            if rec.get("seq") != idx:
                return False, f"Sequence mismatch at line {idx}: got {rec.get('seq')}"
            if rec.get("prev_hash") != prev:
                return False, f"prev_hash broken at seq {idx}"
            expected = self._record_hash({k: v for k, v in rec.items() if k != "record_hash"})
            if rec.get("record_hash") != expected:
                return False, f"record_hash tamper detected at seq {idx}"
            prev = expected
        return True, f"OK ({len(recs)} records)"

    def open_trial_ids(self) -> list[str]:
        dev_open: set[str] = set()
        exam_open: set[str] = set()
        for rec in self._read_records_unlocked():
            ev = rec.get("event")
            tid = rec.get("payload", {}).get("trial_id")
            if not tid:
                continue
            if ev == "PRE_REGISTERED":
                dev_open.add(tid)
            elif ev in ("COMPLETED", "KILLED", "FAILED"):
                dev_open.discard(tid)
            elif ev == "EXAM_START":
                exam_open.add(tid)
            elif ev in ("EXAM_PASS", "EXAM_FAILED", "EXAM_COMPLETE"):
                exam_open.discard(tid)
        return sorted(dev_open | exam_open)
