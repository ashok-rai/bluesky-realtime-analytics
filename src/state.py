"""Persistent pipeline state: resume cursor and batch manifest.

State lives under ``state/`` (gitignored). ``cursor.json`` holds the last
``payload.seq`` processed; ``batches.jsonl`` is an append-only manifest of
batch statuses (last record per batch wins).
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

CURSOR_FILE = "cursor.json"
MANIFEST_FILE = "batches.jsonl"


def load_cursor(state_dir: Path) -> int | None:
    """Return the last processed seq, or None if no cursor was saved."""
    path = Path(state_dir) / CURSOR_FILE
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except json.JSONDecodeError:
        logger.warning("Corrupt cursor file %s; starting fresh", path)
        return None
    seq = data.get("seq")
    return seq if isinstance(seq, int) else None


def save_cursor(state_dir: Path, seq: int) -> Path:
    """Atomically persist the resume cursor (temp file + os.replace)."""
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    path = state_dir / CURSOR_FILE
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps({"seq": seq, "ts": datetime.now(timezone.utc).isoformat()}), encoding="utf-8")
    os.replace(tmp, path)
    return path


def append_manifest(state_dir: Path, record: dict[str, Any]) -> Path:
    """Append one status record to ``batches.jsonl``; ``ts`` is added if absent."""
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    record = dict(record)
    record.setdefault("ts", datetime.now(timezone.utc).isoformat())
    path = state_dir / MANIFEST_FILE
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    return path


def latest_statuses(state_dir: Path) -> dict[str, dict[str, Any]]:
    """Fold the manifest into ``{batch_id: record}`` — last record wins."""
    statuses: dict[str, dict[str, Any]] = {}
    path = Path(state_dir) / MANIFEST_FILE
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return statuses
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            logger.warning("Skipping malformed manifest line in %s", path)
            continue
        batch_id = record.get("batch_id")
        if batch_id:
            statuses[batch_id] = record
    return statuses
