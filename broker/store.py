"""SQLite persistence for restart safety.

The broker saves a snapshot after every public operation, in one transaction,
so the database always holds a consistent state. The snapshot includes the
pending event queue and the provider's random state, so a restarted broker
continues exactly where the old one stopped (same results as no restart).

Rows that can no longer change (finished jobs, closed nodes, ended run
segments) are written once and then skipped.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id   TEXT PRIMARY KEY,
    team     TEXT NOT NULL,
    idem_key TEXT,
    data     TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_idem ON jobs (team, idem_key) WHERE idem_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    data    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS segments (
    seg_id INTEGER PRIMARY KEY,
    data   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class Store:
    def __init__(self, path: str) -> None:
        self.path = path
        # One connection shared by the API's worker threads; the broker's lock
        # makes sure only one thread uses it at a time.
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        if path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    def has_state(self) -> bool:
        row = self.conn.execute("SELECT 1 FROM meta WHERE key = 'state'").fetchone()
        return row is not None

    def save(
        self,
        jobs: list[dict[str, Any]],
        nodes: list[dict[str, Any]],
        segments: list[tuple[int, dict[str, Any]]],
        meta: dict[str, Any],
    ) -> None:
        """Write changed rows and the meta state atomically."""
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            # ON CONFLICT ... DO UPDATE keeps the rowid, so rows load back in creation order.
            c.executemany(
                "INSERT INTO jobs (job_id, team, idem_key, data) VALUES (?, ?, ?, ?) "
                "ON CONFLICT (job_id) DO UPDATE SET data = excluded.data",
                [(j["job_id"], j["team"], j["idempotency_key"], json.dumps(j)) for j in jobs],
            )
            c.executemany(
                "INSERT INTO nodes (node_id, data) VALUES (?, ?) "
                "ON CONFLICT (node_id) DO UPDATE SET data = excluded.data",
                [(n["node"]["node_id"], json.dumps(n)) for n in nodes],
            )
            c.executemany(
                "INSERT INTO segments (seg_id, data) VALUES (?, ?) "
                "ON CONFLICT (seg_id) DO UPDATE SET data = excluded.data",
                [(i, json.dumps(s)) for i, s in segments],
            )
            c.execute(
                "INSERT INTO meta (key, value) VALUES ('state', ?) "
                "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                (json.dumps(meta),),
            )
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise

    def load(self) -> dict[str, Any]:
        c = self.conn
        row = c.execute("SELECT value FROM meta WHERE key = 'state'").fetchone()
        return {
            "jobs": [json.loads(d) for (d,) in c.execute("SELECT data FROM jobs ORDER BY rowid")],
            "nodes": [json.loads(d) for (d,) in c.execute("SELECT data FROM nodes ORDER BY rowid")],
            "segments": [
                json.loads(d) for (d,) in c.execute("SELECT data FROM segments ORDER BY seg_id")
            ],
            "meta": json.loads(row[0]) if row else None,
        }
