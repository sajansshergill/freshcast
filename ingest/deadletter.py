"""Dead-letter handling.

Events that fail contract validation at ingest land on a dead-letter topic and
get persisted here for inspection, so bad data is captured -- not dropped, not
forced through. The gate later reports how much traffic a feed is dead-lettering.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

DLQ_DIR = Path("./data/deadletter")


def record(feed: str, raw: bytes | str, error: str) -> Path:
    """Persist one dead-lettered message with the reason it failed."""
    DLQ_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).isoformat()
    entry = {
        "feed": feed,
        "received_at": ts,
        "error": error,
        "payload": raw.decode() if isinstance(raw, bytes) else raw,
    }
    out = DLQ_DIR / f"{feed}.jsonl"
    with open(out, "a") as f:
        f.write(json.dumps(entry) + "\n")
    return out


def load(feed: str) -> list[dict]:
    fp = DLQ_DIR / f"{feed}.jsonl"
    if not fp.exists():
        return []
    with open(fp) as f:
        return [json.loads(line) for line in f if line.strip()]