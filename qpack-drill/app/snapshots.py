"""Persistent store for saved drill scenes (shareable snapshot links).

Each saved scene is one JSON file in the store directory:

* atomic writes (temp file + ``os.replace``) so a crash cannot leave a
  half-written snapshot;
* a bounded registry -- the oldest snapshots are evicted past the limit;
* ids are validated before any path is built, so a crafted id cannot escape
  the store directory.

The directory is plain files on purpose: mount it as a Docker volume and the
saved links survive container restarts (see ``docker-compose.yml``).
"""

from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SNAPSHOT_ID_RE = re.compile(r"^[a-f0-9]{12}$")
RECORD_VERSION = 1


class SnapshotNotFound(KeyError):
    """Raised when a snapshot id is unknown (or malformed)."""


class SnapshotCorrupt(ValueError):
    """Raised when a snapshot file exists but cannot be parsed/validated."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class SnapshotStore:
    def __init__(self, directory: str | Path, max_snapshots: int = 128) -> None:
        self.dir = Path(directory)
        self.max_snapshots = max(1, int(max_snapshots))
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    # ------------------------------------------------------------- helpers
    def _path_for(self, snap_id: str) -> Path:
        if not SNAPSHOT_ID_RE.match(snap_id):
            raise SnapshotNotFound(f"malformed snapshot id {snap_id!r}")
        return self.dir / f"{snap_id}.json"

    @staticmethod
    def _validate_record(record: Any) -> dict[str, Any]:
        if not isinstance(record, dict):
            raise SnapshotCorrupt("snapshot record is not a JSON object")
        if record.get("version") != RECORD_VERSION:
            raise SnapshotCorrupt(f"unsupported snapshot record version {record.get('version')!r}")
        if not SNAPSHOT_ID_RE.match(str(record.get("id", ""))):
            raise SnapshotCorrupt("snapshot record has a malformed id")
        if not isinstance(record.get("meta"), dict):
            raise SnapshotCorrupt("snapshot record is missing meta")
        if not isinstance(record.get("state"), dict):
            raise SnapshotCorrupt("snapshot record is missing state")
        return record

    # -------------------------------------------------------------- write
    def save(self, state: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
        """Persist a new snapshot and return the stored record."""
        snap_id = uuid.uuid4().hex[:12]
        record = {
            "version": RECORD_VERSION,
            "id": snap_id,
            "created_at": _utc_now_iso(),
            "meta": dict(meta, id=snap_id),
            "state": state,
        }
        with self._lock:
            fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(self.dir))
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    json.dump(record, fh, ensure_ascii=False)
                os.replace(tmp_name, self.dir / f"{snap_id}.json")
            except BaseException:
                try:
                    os.unlink(tmp_name)
                except OSError:
                    pass
                raise
            self._evict()
        return record

    def _evict(self) -> None:
        files = sorted(
            self.dir.glob("*.json"),
            key=lambda p: (p.stat().st_mtime, p.name),
        )
        for old in files[: max(0, len(files) - self.max_snapshots)]:
            try:
                old.unlink()
            except OSError:
                pass

    # --------------------------------------------------------------- read
    def get(self, snap_id: str) -> dict[str, Any]:
        """Return the full record (meta + state) for ``snap_id``."""
        path = self._path_for(snap_id)
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            raise SnapshotNotFound(f"snapshot {snap_id} not found") from None
        except OSError as exc:
            raise SnapshotNotFound(f"snapshot {snap_id} unreadable: {exc}") from None
        try:
            record = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise SnapshotCorrupt(f"snapshot {snap_id} is not valid JSON: {exc}") from None
        record = self._validate_record(record)
        if record["id"] != snap_id:
            raise SnapshotCorrupt(f"snapshot {snap_id} id mismatch")
        return record

    def list(self) -> list[dict[str, Any]]:
        """Return metas of all snapshots, newest first.

        Corrupt files are skipped (they do not block the good links); a
        restore attempt against them still surfaces the corruption error.
        Ordering uses the file mtime (nanosecond resolution) so snapshots
        saved within the same second still sort deterministically.
        """
        metas: list[tuple[int, dict[str, Any]]] = []
        for path in self.dir.glob("*.json"):
            try:
                record = self._validate_record(json.loads(path.read_text(encoding="utf-8")))
                mtime_ns = path.stat().st_mtime_ns
            except (SnapshotCorrupt, json.JSONDecodeError, OSError):
                continue
            meta = dict(record["meta"])
            meta.setdefault("id", record["id"])
            meta.setdefault("created_at", record.get("created_at", ""))
            metas.append((mtime_ns, meta))
        metas.sort(key=lambda item: (item[0], item[1].get("id", "")), reverse=True)
        return [meta for _, meta in metas]

    def delete(self, snap_id: str) -> bool:
        path = self._path_for(snap_id)
        with self._lock:
            try:
                path.unlink()
            except FileNotFoundError:
                return False
        return True
