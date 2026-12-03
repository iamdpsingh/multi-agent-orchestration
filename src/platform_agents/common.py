"""Small private SQLite and deterministic JSON utilities, local POSIX scope."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path


class ComponentError(ValueError):
    pass


def canonical(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )


def sha(value):
    return hashlib.sha256(
        value if isinstance(value, bytes) else canonical(value).encode()
    ).hexdigest()


def stamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ComponentError("Timezone-aware timestamp required")
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def now():
    return stamp(datetime.now(UTC))


def read_json(path, max_bytes=10 * 1024 * 1024):
    with Path(path).open("rb") as handle:
        data = handle.read(max_bytes + 1)
    if len(data) > max_bytes:
        raise ComponentError("Input size limit exceeded")
    return json.loads(data)


class Database:
    def __init__(self, path, component, schema):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        if self.path.parent.stat().st_mode & 0o077 or self.path.is_symlink():
            raise ComponentError("Private non-symlink storage required")
        fresh = not self.path.exists()
        if fresh:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            os.close(fd)
        if self.path.stat().st_mode & 0o077:
            raise ComponentError("Database must be private")
        with closing(sqlite3.connect(self.path)) as db:
            if fresh:
                db.executescript(schema)
                db.execute(f"PRAGMA user_version={int(component)}")
            if db.execute("PRAGMA user_version").fetchone()[0] != component:
                raise ComponentError("Incompatible database schema")
        self.component = component

    @contextmanager
    def transaction(self, timeout=10):
        if self.path.is_symlink() or self.path.stat().st_mode & 0o077:
            raise ComponentError("Database permissions changed")
        with closing(sqlite3.connect(self.path, timeout=timeout)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise
