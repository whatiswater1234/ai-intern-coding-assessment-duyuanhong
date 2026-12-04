import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from threading import Lock


TERMINAL = frozenset({"succeeded", "failed", "timeout", "cancelled"})


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Store:
    """Serialize short SQLite transactions; never hold the lock during execution."""

    def __init__(self, path):
        self.lock = Lock()
        self.connection = sqlite3.connect(path, check_same_thread=False)
        self.connection.row_factory = sqlite3.Row
        try:
            self.connection.executescript("""
                PRAGMA foreign_keys = ON;
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY NOT NULL,
                    source TEXT NOT NULL,
                    task_type TEXT NOT NULL,
                    timeout_seconds INTEGER NOT NULL,
                    status TEXT NOT NULL CHECK (status IN
                        ('queued','running','succeeded','failed','timeout','cancelled')),
                    created_at TEXT NOT NULL,
                    started_at TEXT,
                    finished_at TEXT,
                    exit_code INTEGER,
                    error TEXT,
                    cancel_requested INTEGER NOT NULL DEFAULT 0
                );
                CREATE INDEX IF NOT EXISTS task_status ON tasks(status);
                CREATE TABLE IF NOT EXISTS logs (
                    task_id TEXT PRIMARY KEY REFERENCES tasks(id),
                    data BLOB NOT NULL DEFAULT X'',
                    truncated INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS artifacts (
                    task_id TEXT NOT NULL REFERENCES tasks(id),
                    name TEXT NOT NULL,
                    content BLOB NOT NULL,
                    PRIMARY KEY (task_id, name)
                );
            """)
        except Exception:
            self.close()
            raise

    def close(self):
        self.connection.close()

    @contextmanager
    def transaction(self):
        with self.lock, self.connection:
            yield self.connection

    @staticmethod
    def _task(db, task_id):
        row = db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            return None
        return {**dict(row), "cancel_requested": bool(row["cancel_requested"])}

    def get(self, task_id):
        with self.transaction() as db:
            return self._task(db, task_id)

    def enqueue(self, task_id, source, task_type, timeout_seconds, max_queued):
        with self.transaction() as db:
            queued = db.execute("SELECT COUNT(*) FROM tasks WHERE status = 'queued'").fetchone()[0]
            if queued >= max_queued:
                return None
            db.execute("""
                INSERT INTO tasks (id, source, task_type, timeout_seconds, status, created_at)
                VALUES (?, ?, ?, ?, 'queued', ?)
            """, (task_id, source, task_type, timeout_seconds, utc_now()))
            db.execute("INSERT INTO logs (task_id) VALUES (?)", (task_id,))
            return self._task(db, task_id)

    def claim(self):
        with self.transaction() as db:
            row = db.execute("""
                SELECT id FROM tasks WHERE status = 'queued' ORDER BY rowid LIMIT 1
            """).fetchone()
            if row is None:
                return None
            db.execute("UPDATE tasks SET status = 'running', started_at = ? WHERE id = ?",
                       (utc_now(), row["id"]))
            return self._task(db, row["id"])

    def request_cancel(self, task_id):
        with self.transaction() as db:
            db.execute("""
                UPDATE tasks SET status = 'cancelled', cancel_requested = 1, finished_at = ?,
                    error = 'cancelled_by_user'
                WHERE id = ? AND status = 'queued'
            """, (utc_now(), task_id))
            db.execute("""
                UPDATE tasks SET cancel_requested = 1
                WHERE id = ? AND status = 'running' AND cancel_requested = 0
            """, (task_id,))
            return self._task(db, task_id)

    def finish(self, task_id, outcome):
        with self.transaction() as db:
            updated = db.execute("""
                UPDATE tasks SET status = ?, finished_at = ?, exit_code = ?, error = ?
                WHERE id = ? AND status = 'running'
            """, (outcome.status, utc_now(), outcome.exit_code, outcome.error, task_id))
            if updated.rowcount and outcome.artifact is not None:
                name, content = outcome.artifact
                db.execute("INSERT INTO artifacts VALUES (?, ?, ?)", (task_id, name, content))

    def fail_unfinished(self, error, *, queued_only=False):
        with self.transaction() as db:
            db.execute("""
                UPDATE tasks SET status = 'failed', finished_at = ?, error = ?
                WHERE status = 'queued' OR (status = 'running' AND ?)
            """, (utc_now(), error, not queued_only))

    def append_log(self, task_id, content, truncated):
        with self.transaction() as db:
            db.execute("""
                UPDATE logs SET data = CAST(data || ? AS BLOB), truncated = truncated OR ?
                WHERE task_id = ?
            """, (content, truncated, task_id))

    def get_log(self, task_id):
        with self.transaction() as db:
            return db.execute("SELECT data, truncated FROM logs WHERE task_id = ?",
                              (task_id,)).fetchone()

    def list_artifacts(self, task_id):
        with self.transaction() as db:
            task = self._task(db, task_id)
            if task is None:
                return None
            artifacts = db.execute("""
                SELECT name, length(content) AS size_bytes FROM artifacts
                WHERE task_id = ? ORDER BY name
            """, (task_id,)).fetchall()
            return task["status"], [dict(row) for row in artifacts]

    def get_artifact(self, task_id, name):
        with self.transaction() as db:
            row = db.execute("SELECT content FROM artifacts WHERE task_id = ? AND name = ?",
                             (task_id, name)).fetchone()
            return row["content"] if row is not None else None
