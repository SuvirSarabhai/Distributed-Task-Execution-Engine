"""SQLite-backed priority queue with durable workflow checkpoints."""

import json
import math
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from graphlib import TopologicalSorter
from typing import Any
from uuid import uuid4


@dataclass(frozen=True)
class TaskSpec:
    key: str
    handler: str
    input: Any = None
    depends_on: tuple[str, ...] = ()
    priority: int = 0
    max_attempts: int = 3
    backoff_seconds: float = 0.25


@dataclass(frozen=True)
class Claim:
    task_id: int
    token: str
    handler: str
    input: Any
    dependencies: dict[str, Any]


_SCHEMA = """
CREATE TABLE IF NOT EXISTS task (
    id INTEGER PRIMARY KEY,
    workflow TEXT NOT NULL,
    key TEXT NOT NULL,
    handler TEXT NOT NULL,
    input TEXT NOT NULL,
    priority INTEGER NOT NULL,
    max_attempts INTEGER NOT NULL,
    backoff_seconds REAL NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempt INTEGER NOT NULL DEFAULT 0,
    submitted_at REAL NOT NULL,
    ready_at REAL NOT NULL,
    worker TEXT,
    token TEXT,
    lease_until REAL,
    result TEXT,
    error TEXT,
    UNIQUE (workflow, key)
);
CREATE TABLE IF NOT EXISTS dependency (
    task_id INTEGER NOT NULL REFERENCES task(id),
    parent_id INTEGER NOT NULL REFERENCES task(id),
    PRIMARY KEY (task_id, parent_id)
);
CREATE TABLE IF NOT EXISTS trace (
    id INTEGER PRIMARY KEY,
    task_id INTEGER NOT NULL REFERENCES task(id),
    at REAL NOT NULL,
    event TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    worker TEXT,
    detail TEXT
);
CREATE TABLE IF NOT EXISTS dispatch_limit (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    rate REAL,
    next_at REAL NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO dispatch_limit (id) VALUES (1);
CREATE INDEX IF NOT EXISTS task_ready ON task (priority DESC, id, ready_at)
    WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS task_lease ON task (lease_until) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS task_dead ON task (id) WHERE state = 'dead';
CREATE INDEX IF NOT EXISTS dependency_parent ON dependency (parent_id, task_id);
CREATE INDEX IF NOT EXISTS trace_task ON trace (task_id, id);
"""

_READY = """
SELECT * FROM task AS candidate
WHERE candidate.state = 'pending' AND candidate.ready_at <= ?
AND NOT EXISTS (
    SELECT 1 FROM dependency JOIN task AS parent ON parent.id = dependency.parent_id
    WHERE dependency.task_id = candidate.id AND parent.state <> 'done'
)
ORDER BY candidate.priority DESC, candidate.id
LIMIT 1
"""

_EXPIRED = "SELECT * FROM task WHERE state = 'running' AND lease_until <= ?"


def _encode(value):
    return json.dumps(value, allow_nan=False)


class TaskQueue:
    """A connection to a local SQLite queue. Open one per process or thread."""

    def __init__(self, path, *, clock=time.time):
        self.clock = clock
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        try:
            self.db.execute("PRAGMA journal_mode = WAL")
            self.db.execute("PRAGMA foreign_keys = ON")
            self.db.executescript(_SCHEMA)
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.db.close()

    @contextmanager
    def _write(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.clock()
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def submit(self, tasks):
        """Atomically submit a DAG and return its workflow ID."""
        specs = {}
        for task in tasks:
            if (not isinstance(task.key, str) or not task.key or task.key in specs
                    or not isinstance(task.handler, str) or not task.handler):
                raise ValueError("Task keys must be unique and keys and handlers must be nonempty")
            if not isinstance(task.priority, int):
                raise ValueError("Priority must be an integer")
            if len(set(task.depends_on)) != len(task.depends_on):
                raise ValueError(f"Duplicate dependencies for task {task.key!r}")
            if (not isinstance(task.max_attempts, int) or not 1 <= task.max_attempts <= 32
                    or not math.isfinite(task.backoff_seconds) or task.backoff_seconds < 0):
                raise ValueError("Use 1 to 32 attempts and a finite nonnegative backoff")
            specs[task.key] = task
        if not specs:
            raise ValueError("A workflow requires at least one task")
        graph = {key: task.depends_on for key, task in specs.items()}
        unknown = {parent for parents in graph.values() for parent in parents} - specs.keys()
        if unknown:
            raise ValueError(f"Unknown dependencies: {sorted(unknown)!r}")
        TopologicalSorter(graph).prepare()

        workflow = uuid4().hex
        ids = {}
        with self._write() as now:
            for key, task in specs.items():
                ids[key] = self.db.execute(
                    """INSERT INTO task (workflow, key, handler, input, priority, max_attempts,
                                         backoff_seconds, submitted_at, ready_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (workflow, key, task.handler, _encode(task.input), task.priority,
                     task.max_attempts, task.backoff_seconds, now, now),
                ).lastrowid
            self.db.executemany(
                "INSERT INTO dependency (task_id, parent_id) VALUES (?, ?)",
                ((ids[key], ids[parent]) for key, parents in graph.items() for parent in parents),
            )
            self.db.executemany(
                "INSERT INTO trace (task_id, at, event, attempt) VALUES (?, ?, 'submitted', 0)",
                ((task_id, now) for task_id in ids.values()),
            )
        return workflow

    def set_dispatch_rate(self, per_second):
        """Set a shared claim rate for every worker, or use None to disable it."""
        if per_second is not None and (
            not math.isfinite(per_second) or per_second <= 0 or not math.isfinite(1 / per_second)
        ):
            raise ValueError("The dispatch rate must be positive and finite")
        with self._write() as now:
            self.db.execute(
                "UPDATE dispatch_limit SET rate = ?, next_at = ? WHERE id = 1", (per_second, now)
            )

    def claim(self, worker, lease_seconds):
        now = self.clock()
        limit = self._limit()
        # Idle workers use read transactions. Recheck under the write lock before claiming.
        expired = self.db.execute(_EXPIRED + " LIMIT 1", (now,)).fetchone()
        if not expired and (limit["next_at"] > now or not self.db.execute(_READY, (now,)).fetchone()):
            return None
        with self._write() as now:
            for row in self.db.execute(_EXPIRED, (now,)).fetchall():
                self._event(row, now, "lease_expired")
                self._fail(row, now, "Worker heartbeat lease expired")
            limit = self._limit()
            if limit["next_at"] > now:
                return None
            row = self.db.execute(_READY, (now,)).fetchone()
            if row is None:
                return None
            token = uuid4().hex
            self.db.execute(
                """UPDATE task SET state = 'running', attempt = attempt + 1, worker = ?,
                   token = ?, lease_until = ? WHERE id = ?""",
                (worker, token, now + lease_seconds, row["id"]),
            )
            if limit["rate"] is not None:
                self.db.execute(
                    "UPDATE dispatch_limit SET next_at = ? WHERE id = 1", (now + 1 / limit["rate"],)
                )
            self.db.execute(
                "INSERT INTO trace (task_id, at, event, attempt, worker) VALUES (?, ?, 'dispatched', ?, ?)",
                (row["id"], now, row["attempt"] + 1, worker),
            )
            parents = self.db.execute(
                """SELECT parent.key, parent.result FROM dependency
                   JOIN task AS parent ON parent.id = dependency.parent_id WHERE dependency.task_id = ?""",
                (row["id"],),
            )
            return Claim(row["id"], token, row["handler"], json.loads(row["input"]),
                         {parent["key"]: json.loads(parent["result"]) for parent in parents})

    def heartbeat(self, claim, lease_seconds):
        with self._write() as now:
            return self.db.execute(
                """UPDATE task SET lease_until = ? WHERE id = ? AND token = ?
                   AND state = 'running' AND lease_until > ?""",
                (now + lease_seconds, claim.task_id, claim.token, now),
            ).rowcount == 1

    def complete(self, claim, result):
        return self._finish(claim, result=_encode(result))

    def fail(self, claim, error):
        return self._finish(claim, error=str(error))

    def _finish(self, claim, *, result=None, error=None):
        with self._write() as now:
            row = self.db.execute(
                "SELECT * FROM task WHERE id = ? AND token = ? AND state = 'running' AND lease_until > ?",
                (claim.task_id, claim.token, now),
            ).fetchone()
            if row is None:
                return False
            if error is not None:
                self._fail(row, now, error)
            else:
                self.db.execute(
                    """UPDATE task SET state = 'done', result = ?, error = NULL,
                       token = NULL, lease_until = NULL WHERE id = ?""",
                    (result, row["id"]),
                )
                self._event(row, now, "completed")
            return True

    def _fail(self, row, now, error):
        exhausted = row["attempt"] >= row["max_attempts"]
        state = "dead" if exhausted else "pending"
        delay = min(3600, row["backoff_seconds"] * 2 ** (row["attempt"] - 1))
        self.db.execute(
            """UPDATE task SET state = ?, error = ?, ready_at = ?,
               worker = NULL, token = NULL, lease_until = NULL WHERE id = ?""",
            (state, error, now if exhausted else now + delay, row["id"]),
        )
        self._event(row, now, "dead_lettered" if exhausted else "retry_scheduled", error)
        if exhausted:
            descendants = self.db.execute(
                """WITH RECURSIVE descendants(id) AS (
                       SELECT task_id FROM dependency WHERE parent_id = ?
                       UNION
                       SELECT dependency.task_id FROM dependency JOIN descendants
                       ON dependency.parent_id = descendants.id
                   )
                   SELECT task.* FROM task JOIN descendants ON task.id = descendants.id
                   WHERE task.state = 'pending'""",
                (row["id"],),
            ).fetchall()
            for child in descendants:
                reason = f"Dependency {row['key']} exhausted its attempts"
                self.db.execute(
                    "UPDATE task SET state = 'blocked', error = ? WHERE id = ?", (reason, child["id"])
                )
                self._event(child, now, "blocked", reason)

    def _limit(self):
        return self.db.execute("SELECT rate, next_at FROM dispatch_limit WHERE id = 1").fetchone()

    def _event(self, row, now, event, detail=None):
        self.db.execute(
            "INSERT INTO trace (task_id, at, event, attempt, worker, detail) VALUES (?, ?, ?, ?, ?, ?)",
            (row["id"], now, event, row["attempt"], row["worker"], detail),
        )

    def snapshot(self, workflow):
        """Return task states and decoded checkpoints, keyed by task key."""
        rows = self.db.execute(
            """SELECT key, state, attempt, priority, worker, result, error
               FROM task WHERE workflow = ? ORDER BY id""", (workflow,)
        )
        return {row["key"]: dict(row, result=json.loads(row["result"]) if row["result"] else None)
                for row in rows}

    def dead_letters(self):
        return [dict(row, input=json.loads(row["input"])) for row in self.db.execute(
            "SELECT workflow, key, handler, input, attempt, error FROM task WHERE state = 'dead' ORDER BY id"
        )]

    def traces(self, workflow):
        return [dict(row) for row in self.db.execute(
            """SELECT task.key, trace.at, trace.event, trace.attempt, trace.worker, trace.detail
               FROM trace JOIN task ON task.id = trace.task_id
               WHERE task.workflow = ? ORDER BY trace.id""", (workflow,)
        )]
