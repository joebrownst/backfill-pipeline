"""Atomic JSON checkpoint store keyed by (table, partition)."""

from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class StateStore:
    """Persists per-partition status so a backfill can resume safely."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._data: dict[str, dict[str, Any]] = {}
        if self.path.exists():
            self._data = json.loads(self.path.read_text(encoding="utf-8"))

    @staticmethod
    def _key(table: str, partition: str) -> str:
        return f"{table}:{partition}"

    def status(self, table: str, partition: str) -> str | None:
        entry = self._data.get(self._key(table, partition))
        return entry["status"] if entry else None

    def is_committed(self, table: str, partition: str) -> bool:
        return self.status(table, partition) == "committed"

    def mark(self, table: str, partition: str, status: str, detail: str = "") -> None:
        self._data[self._key(table, partition)] = {
            "table": table,
            "partition": partition,
            "status": status,
            "detail": detail,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        self._flush()

    def _flush(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(self._data, handle, indent=2, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, self.path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
