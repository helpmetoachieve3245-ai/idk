"""
store.py — append-only message log + summary DAG + plan persistence.

The persistent memory layer. Three tables and one invariant:

  messages  — APPEND ONLY. No update. No delete.
  summaries — summary DAG. Each node points to its sources via
              source_msg_ids (leaf nodes) or source_summary_ids (parent nodes).
  plan      — objective + todo list, disk-persisted across sessions.

Views are PROJECTED from the log, never modify it. This is the difference
between this design and Claude Code's destructive compaction: nothing is
ever cleared, only hidden from the current view. Every hidden message is
recoverable via expand() or search().

Usage:
    store = Store("~/.agent/memory.db")
    mid = store.append_message(sid, "user", "hello")
    sid_summary = store.append_summary(sid, 0, "User said hello",
                                        source_msg_ids=[mid])
    view = store.get_view(sid, budget_tokens=40_000)
    store.save_plan(sid, "do X", [{"content": "step 1", "status": "pending"}])
"""
from __future__ import annotations

import json
import hashlib
import os
import re
import sqlite3
import tempfile
import time
from typing import Any, Callable

from agent_contracts import TaskLifecycleEvent


PROCESS_WAKE_WINDOW_SECONDS = 60
PROCESS_WAKE_MAX_PER_WINDOW = 6


SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id  TEXT NOT NULL,
    role        TEXT NOT NULL,
    content     TEXT NOT NULL,
    tool_calls  TEXT,
    tool_use_id TEXT,
    timestamp   REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_session ON messages(session_id, id);

CREATE TABLE IF NOT EXISTS summaries (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id         TEXT NOT NULL,
    depth              INTEGER NOT NULL,
    content            TEXT NOT NULL,
    token_count        INTEGER NOT NULL,
    source_msg_ids     TEXT,
    source_summary_ids TEXT,
    created_at         REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_summaries_session ON summaries(session_id, depth);

CREATE TABLE IF NOT EXISTS plan (
    session_id  TEXT PRIMARY KEY,
    objective   TEXT NOT NULL,
    items       TEXT NOT NULL,
    focus       TEXT,
    updated_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS task_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id  TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    task_id     TEXT NOT NULL,
    status      TEXT NOT NULL,
    payload     TEXT NOT NULL,
    created_at  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_events_run
    ON task_events(session_id, run_id, id);

CREATE TABLE IF NOT EXISTS task_runs (
    run_id       TEXT PRIMARY KEY,
    session_id   TEXT NOT NULL,
    project_root TEXT NOT NULL,
    payload      TEXT NOT NULL,
    updated_at   REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_runs_project
    ON task_runs(project_root, updated_at);

CREATE TABLE IF NOT EXISTS process_tasks (
    session_id   TEXT NOT NULL,
    project_root TEXT NOT NULL,
    task_id      TEXT NOT NULL,
    status       TEXT NOT NULL,
    payload      TEXT NOT NULL,
    updated_at   REAL NOT NULL,
    PRIMARY KEY (session_id, project_root, task_id)
);
CREATE INDEX IF NOT EXISTS idx_process_tasks_session
    ON process_tasks(session_id, project_root, updated_at);

CREATE TABLE IF NOT EXISTS process_task_idempotency (
    session_id       TEXT NOT NULL,
    project_root     TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    request_hash     TEXT NOT NULL,
    task_id          TEXT NOT NULL,
    created_at       REAL NOT NULL,
    PRIMARY KEY (session_id, project_root, idempotency_key)
);

CREATE TABLE IF NOT EXISTS tool_execution_journal (
    session_id    TEXT NOT NULL,
    project_root  TEXT NOT NULL,
    tool_use_id   TEXT NOT NULL,
    tool_name     TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    state         TEXT NOT NULL,
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL,
    PRIMARY KEY (session_id, project_root, tool_use_id)
);

CREATE TABLE IF NOT EXISTS process_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id   TEXT NOT NULL,
    project_root TEXT NOT NULL,
    task_id      TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    payload      TEXT NOT NULL,
    created_at   REAL NOT NULL,
    UNIQUE(session_id, project_root, event_id)
);
CREATE INDEX IF NOT EXISTS idx_process_events_pending
    ON process_events(session_id, project_root, id);

CREATE TABLE IF NOT EXISTS process_wake_turns (
    wake_id       TEXT PRIMARY KEY,
    session_id    TEXT NOT NULL,
    project_root  TEXT NOT NULL,
    owner_agent_id TEXT,
    prompt        TEXT NOT NULL,
    event_ids     TEXT NOT NULL,
    state         TEXT NOT NULL,
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_process_wake_turns_session
    ON process_wake_turns(session_id, project_root, state, created_at);

CREATE TABLE IF NOT EXISTS process_wake_receipts (
    session_id    TEXT NOT NULL,
    project_root  TEXT NOT NULL,
    event_id      TEXT NOT NULL,
    wake_id       TEXT NOT NULL,
    task_id       TEXT,
    sequence      INTEGER,
    received_at   REAL NOT NULL,
    PRIMARY KEY (session_id, project_root, event_id)
);

CREATE TABLE IF NOT EXISTS process_wake_cursors (
    session_id          TEXT NOT NULL,
    project_root        TEXT NOT NULL,
    task_id             TEXT NOT NULL,
    high_water_sequence INTEGER NOT NULL,
    PRIMARY KEY (session_id, project_root, task_id)
);

CREATE TABLE IF NOT EXISTS task_idempotency (
    session_id       TEXT NOT NULL,
    project_root     TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    request_hash     TEXT NOT NULL,
    run_id           TEXT NOT NULL,
    created_at       REAL NOT NULL,
    PRIMARY KEY (session_id, project_root, idempotency_key)
);

CREATE TABLE IF NOT EXISTS workflow_definitions (
    project_root  TEXT NOT NULL,
    workflow_id   TEXT NOT NULL,
    version       INTEGER NOT NULL,
    owner_session TEXT NOT NULL,
    status        TEXT NOT NULL,
    definition    TEXT NOT NULL,
    created_at    REAL NOT NULL,
    promoted_at   REAL,
    PRIMARY KEY (project_root, workflow_id, version)
);
CREATE INDEX IF NOT EXISTS idx_workflows_project_status
    ON workflow_definitions(project_root, status, workflow_id, version);

CREATE TABLE IF NOT EXISTS workflow_runs (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    project_root  TEXT NOT NULL,
    workflow_id   TEXT NOT NULL,
    version       INTEGER NOT NULL,
    session_id    TEXT NOT NULL,
    query_id      TEXT NOT NULL,
    succeeded     INTEGER NOT NULL,
    created_at    REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_workflow_runs
    ON workflow_runs(project_root, workflow_id, version, succeeded);

CREATE TABLE IF NOT EXISTS mcp_catalog_snapshots (
    project_root       TEXT NOT NULL,
    server_name        TEXT NOT NULL,
    protocol_generation TEXT NOT NULL,
    catalog_revision   INTEGER NOT NULL,
    snapshot_hash      TEXT NOT NULL,
    payload            TEXT NOT NULL,
    stale              INTEGER NOT NULL DEFAULT 0,
    last_error         TEXT,
    fetched_at         REAL NOT NULL,
    PRIMARY KEY (project_root, server_name)
);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    content,
    content='messages',
    content_rowid='id'
);
"""


class Store:
    def __init__(self, path: str):
        expanded = os.path.expanduser(path)
        self.path = os.path.abspath(expanded)
        self.artifact_dir = self.path + ".artifacts"
        parent = os.path.dirname(expanded)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self.db = sqlite3.connect(expanded, check_same_thread=False)
        try:
            os.chmod(expanded, 0o600)
        except OSError:
            pass
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        receipt_columns = {
            row["name"] for row in self.db.execute(
                "PRAGMA table_info(process_wake_receipts)",
            ).fetchall()
        }
        if "task_id" not in receipt_columns:
            self.db.execute("ALTER TABLE process_wake_receipts ADD COLUMN task_id TEXT")
        if "sequence" not in receipt_columns:
            self.db.execute(
                "ALTER TABLE process_wake_receipts ADD COLUMN sequence INTEGER",
            )
        # Keep FTS5 synced with the message log
        self.db.execute("""
            CREATE TRIGGER IF NOT EXISTS messages_ai
            AFTER INSERT ON messages BEGIN
                INSERT INTO messages_fts(rowid, content)
                VALUES (new.id, new.content);
            END;
        """)
        self.db.commit()

    # ── Messages (append-only) ─────────────────────────────────────────

    def append_message(
        self,
        session_id: str,
        role: str,
        content: str,
        tool_calls: list | None = None,
        tool_use_id: str | None = None,
    ) -> int:
        cur = self.db.execute(
            "INSERT INTO messages (session_id, role, content, tool_calls, "
            "tool_use_id, timestamp) VALUES (?, ?, ?, ?, ?, ?)",
            (
                session_id, role, content,
                json.dumps(tool_calls) if tool_calls else None,
                tool_use_id, time.time(),
            ),
        )
        self.db.commit()
        return cur.lastrowid

    def get_message(self, msg_id: int) -> dict | None:
        row = self.db.execute(
            "SELECT * FROM messages WHERE id = ?", (msg_id,)
        ).fetchone()
        return dict(row) if row else None

    def count_messages(self, session_id: str) -> int:
        row = self.db.execute(
            "SELECT COUNT(*) FROM messages WHERE session_id = ?",
            (session_id,),
        ).fetchone()
        return row[0]

    def list_sessions(self, limit: int = 50) -> list[dict]:
        """List recent sessions using their first user message as a title."""
        bounded_limit = max(1, min(int(limit), 200))
        rows = self.db.execute(
            """SELECT
                   messages.session_id,
                   COUNT(*) AS message_count,
                   MAX(messages.timestamp) AS updated_at,
                   COALESCE((
                       SELECT first_user.content
                       FROM messages AS first_user
                       WHERE first_user.session_id = messages.session_id
                         AND first_user.role = 'user'
                       ORDER BY first_user.id ASC LIMIT 1
                   ), '') AS title,
                   COALESCE((
                       SELECT last_message.content
                       FROM messages AS last_message
                       WHERE last_message.session_id = messages.session_id
                       ORDER BY last_message.id DESC LIMIT 1
                   ), '') AS last_message
               FROM messages
               GROUP BY messages.session_id
               ORDER BY updated_at DESC
               LIMIT ?""",
            (bounded_limit,),
        ).fetchall()
        return [dict(row) for row in rows]

    def get_session_messages(
        self,
        session_id: str,
        limit: int = 200,
    ) -> list[dict]:
        """Load a bounded recent transcript, beginning at a user-message boundary."""
        bounded_limit = max(1, min(int(limit), 1_000))
        rows = self.db.execute(
            "SELECT * FROM messages WHERE session_id=? ORDER BY id DESC LIMIT ?",
            (session_id, bounded_limit),
        ).fetchall()
        messages = [dict(row) for row in reversed(rows)]
        if len(messages) == bounded_limit and messages:
            while messages and messages[0]["role"] != "user":
                messages.pop(0)
        for message in messages:
            message["tool_calls"] = (
                json.loads(message["tool_calls"])
                if message.get("tool_calls") else None
            )
        return messages

    def get_message_id_by_tool_use_id(
        self, session_id: str, tool_use_id: str,
    ) -> int | None:
        row = self.db.execute(
            "SELECT id FROM messages WHERE session_id = ? AND tool_use_id = ? "
            "AND role = 'tool' ORDER BY id DESC LIMIT 1",
            (session_id, tool_use_id),
        ).fetchone()
        return int(row[0]) if row else None

    # ── Summaries (DAG) ────────────────────────────────────────────────

    def append_summary(
        self,
        session_id: str,
        depth: int,
        content: str,
        source_msg_ids: list[int] | None = None,
        source_summary_ids: list[int] | None = None,
    ) -> int:
        if not source_msg_ids and not source_summary_ids:
            raise ValueError(
                "Summary must have at least one source "
                "(source_msg_ids or source_summary_ids)"
            )
        tokens = (len(content) + 3) // 4
        cur = self.db.execute(
            "INSERT INTO summaries (session_id, depth, content, token_count, "
            "source_msg_ids, source_summary_ids, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                session_id, depth, content, tokens,
                json.dumps(source_msg_ids) if source_msg_ids else None,
                json.dumps(source_summary_ids) if source_summary_ids else None,
                time.time(),
            ),
        )
        self.db.commit()
        return cur.lastrowid

    def get_summary(self, summary_id: int) -> dict | None:
        row = self.db.execute(
            "SELECT * FROM summaries WHERE id = ?", (summary_id,)
        ).fetchone()
        return dict(row) if row else None

    def get_root_summary(self, session_id: str) -> dict | None:
        row = self.db.execute(
            "SELECT * FROM summaries WHERE session_id = ? "
            "ORDER BY depth DESC, created_at DESC LIMIT 1",
            (session_id,),
        ).fetchone()
        return dict(row) if row else None

    def expand(
        self,
        node_id: int,
        kind: str = "summary",
        session_id: str | None = None,
    ) -> list[dict]:
        """Recursively expand a summary node down to leaf messages.
        This is the 'decode' path: any summary is reversible to the exact
        originals, byte-for-byte. When supplied, session_id confines reads
        to that session's memory."""
        if kind == "message":
            m = self.get_message(node_id)
            if session_id is not None and m and m["session_id"] != session_id:
                return []
            return [m] if m else []

        s = self.get_summary(node_id)
        if not s or (session_id is not None and s["session_id"] != session_id):
            return []

        out: list[dict] = []
        if s.get("source_summary_ids"):
            for sid in json.loads(s["source_summary_ids"]):
                out.extend(self.expand(sid, kind="summary", session_id=session_id))
        if s.get("source_msg_ids"):
            for mid in json.loads(s["source_msg_ids"]):
                m = self.get_message(mid)
                if m and (session_id is None or m["session_id"] == session_id):
                    out.append(m)
        return out

    # ── Search ─────────────────────────────────────────────────────────

    def search(
        self, query: str, session_id: str, limit: int = 20,
    ) -> list[dict]:
        rows = self.db.execute(
            "SELECT m.* FROM messages_fts f "
            "JOIN messages m ON m.id = f.rowid "
            "WHERE f.content MATCH ? AND m.session_id = ? "
            "ORDER BY m.id DESC LIMIT ?",
            (query, session_id, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    # ── Plan (persists across sessions) ────────────────────────────────

    def save_plan(
        self,
        session_id: str,
        objective: str,
        items: list[dict],
        focus: str | None = None,
    ) -> None:
        self.db.execute(
            "INSERT INTO plan (session_id, objective, items, focus, updated_at) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(session_id) DO UPDATE SET "
            "objective = excluded.objective, "
            "items = excluded.items, "
            "focus = excluded.focus, "
            "updated_at = excluded.updated_at",
            (session_id, objective, json.dumps(items), focus, time.time()),
        )
        self.db.commit()

    def get_plan(self, session_id: str) -> dict | None:
        row = self.db.execute(
            "SELECT * FROM plan WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not row:
            return None
        d = dict(row)
        d["items"] = json.loads(d["items"])
        return d

    def append_task_event(
        self,
        session_id: str,
        run_id: str,
        event: dict,
    ) -> int:
        """Append a sanitized Task lifecycle event to durable session history."""
        if not session_id or not run_id:
            raise ValueError("Task events require session_id and run_id")
        if event.get("type") != "task_lifecycle":
            raise ValueError("Only Task lifecycle events may be persisted here")
        if event.get("run_id") not in (None, run_id):
            raise ValueError("Task event run_id does not match its storage key")
        normalized = TaskLifecycleEvent.model_validate({**event, "run_id": run_id})
        task_id = normalized.task_id
        status = normalized.status
        payload = json.dumps(
            normalized.model_dump(mode="json"), ensure_ascii=True, sort_keys=True,
        )
        now = time.time()
        with self.db:
            cur = self.db.execute(
                "INSERT INTO task_events (session_id, run_id, task_id, status, payload, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (session_id, run_id, task_id, status, payload, now),
            )
            row = self.db.execute(
                "SELECT payload FROM task_runs WHERE session_id = ? AND run_id = ?",
                (session_id, run_id),
            ).fetchone()
            if row:
                run_payload = json.loads(row["payload"])
                progress = run_payload.setdefault("progress", {})
                progress[task_id] = normalized.model_dump(mode="json")
                task_ids = set(run_payload.get("task_specs", {}))
                terminal_statuses = {
                    "succeeded", "failed", "blocked",
                    "needs_escalation", "contract_change_request",
                }
                if task_ids and all(
                    progress.get(node_id, {}).get("status") in terminal_statuses
                    for node_id in task_ids
                ):
                    run_payload["run_status"] = "finalizing"
                elif run_payload.get("run_status") != "cancelling":
                    run_payload["run_status"] = "running"
                self.db.execute(
                    "UPDATE task_runs SET payload = ?, updated_at = ? "
                    "WHERE session_id = ? AND run_id = ?",
                    (
                        json.dumps(run_payload, ensure_ascii=True, sort_keys=True),
                        now,
                        session_id,
                        run_id,
                    ),
                )
        return int(cur.lastrowid)

    def get_task_events(self, session_id: str, run_id: str) -> list[dict]:
        rows = self.db.execute(
            "SELECT payload FROM task_events WHERE session_id = ? AND run_id = ? ORDER BY id",
            (session_id, run_id),
        ).fetchall()
        return [json.loads(row["payload"]) for row in rows]

    def put_artifact(self, source_path: str) -> dict[str, int | str]:
        """Stream a workspace file into the local SHA-256 content store."""
        os.makedirs(self.artifact_dir, mode=0o700, exist_ok=True)
        try:
            os.chmod(self.artifact_dir, 0o700)
        except OSError:
            pass
        fd, temporary = tempfile.mkstemp(prefix=".artifact-", dir=self.artifact_dir)
        digest = hashlib.sha256()
        size_bytes = 0
        try:
            with os.fdopen(fd, "wb") as destination, open(source_path, "rb") as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    destination.write(chunk)
                    digest.update(chunk)
                    size_bytes += len(chunk)
                destination.flush()
                os.fsync(destination.fileno())
            sha256 = digest.hexdigest()
            shard = os.path.join(self.artifact_dir, sha256[:2])
            os.makedirs(shard, mode=0o700, exist_ok=True)
            try:
                os.chmod(shard, 0o700)
            except OSError:
                pass
            destination_path = os.path.join(shard, sha256[2:])
            if os.path.exists(destination_path):
                os.unlink(temporary)
            else:
                os.replace(temporary, destination_path)
            return {"sha256": sha256, "size_bytes": size_bytes, "storage_key": sha256}
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def get_artifact_path(self, storage_key: str) -> str | None:
        if not isinstance(storage_key, str) or not re.fullmatch(r"[0-9a-f]{64}", storage_key):
            return None
        path = os.path.join(self.artifact_dir, storage_key[:2], storage_key[2:])
        if not os.path.isfile(path):
            return None
        digest = hashlib.sha256()
        try:
            with open(path, "rb") as artifact:
                for chunk in iter(lambda: artifact.read(1024 * 1024), b""):
                    digest.update(chunk)
        except OSError:
            return None
        return path if digest.hexdigest() == storage_key else None

    def save_workflow_definition(
        self,
        project_root: str,
        session_id: str,
        definition: dict,
    ) -> None:
        workflow_id = definition.get("id")
        version = definition.get("version")
        if not session_id or not isinstance(workflow_id, str) or not isinstance(version, int):
            raise ValueError("Workflow definitions require a session, ID, and integer version")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "INSERT INTO workflow_definitions "
                "(project_root, workflow_id, version, owner_session, status, definition, created_at) "
                "VALUES (?, ?, ?, ?, 'quarantined', ?, ?)",
                (
                    canonical_root,
                    workflow_id,
                    version,
                    session_id,
                    json.dumps(definition, ensure_ascii=True, sort_keys=True),
                    time.time(),
                ),
            )

    def get_workflow_definition(
        self,
        project_root: str,
        workflow_id: str,
        version: int,
        session_id: str,
    ) -> dict | None:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        row = self.db.execute(
            "SELECT definition FROM workflow_definitions WHERE project_root = ? "
            "AND workflow_id = ? AND version = ? "
            "AND (owner_session = ? OR status = 'promoted')",
            (canonical_root, workflow_id, version, session_id),
        ).fetchone()
        return json.loads(row["definition"]) if row else None

    def list_workflow_definitions(
        self,
        project_root: str,
        session_id: str,
    ) -> list[dict]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        rows = self.db.execute(
            "SELECT workflow_id, version, owner_session, status, definition, "
            "(SELECT COUNT(*) FROM workflow_runs r WHERE "
            "r.project_root = workflow_definitions.project_root "
            "AND r.workflow_id = workflow_definitions.workflow_id "
            "AND r.version = workflow_definitions.version AND r.succeeded = 1) "
            "AS successful_runs, "
            "(SELECT COUNT(DISTINCT query_id) FROM workflow_runs r WHERE "
            "r.project_root = workflow_definitions.project_root "
            "AND r.workflow_id = workflow_definitions.workflow_id "
            "AND r.version = workflow_definitions.version AND r.succeeded = 1) "
            "AS successful_query_runs "
            "FROM workflow_definitions WHERE project_root = ? "
            "AND (owner_session = ? OR status = 'promoted') "
            "ORDER BY workflow_id, version",
            (canonical_root, session_id),
        ).fetchall()
        return [{
            "id": row["workflow_id"],
            "version": row["version"],
            "owner_session": row["owner_session"],
            "status": row["status"],
            "definition": json.loads(row["definition"]),
            "successful_runs": int(row["successful_runs"]),
            "successful_query_runs": int(row["successful_query_runs"]),
        } for row in rows]

    def record_workflow_run(
        self,
        project_root: str,
        workflow_id: str,
        version: int,
        session_id: str,
        query_id: str,
        succeeded: bool,
    ) -> None:
        if not session_id or not query_id:
            raise ValueError("Workflow runs require session and query IDs")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "INSERT INTO workflow_runs "
                "(project_root, workflow_id, version, session_id, query_id, succeeded, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    canonical_root, workflow_id, version, session_id, query_id,
                    int(succeeded), time.time(),
                ),
            )

    def promote_workflow_definition(
        self,
        project_root: str,
        workflow_id: str,
        version: int,
        session_id: str,
        *,
        min_successful_runs: int = 3,
        min_query_runs: int = 2,
    ) -> dict[str, int]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            row = self.db.execute(
                "SELECT owner_session, status FROM workflow_definitions "
                "WHERE project_root = ? AND workflow_id = ? AND version = ?",
                (canonical_root, workflow_id, version),
            ).fetchone()
            if row is None or row["owner_session"] != session_id:
                raise ValueError("Only the owning session can promote its workflow")
            if row["status"] != "quarantined":
                raise ValueError("Only quarantined workflows can be promoted")
            usage = self.db.execute(
                "SELECT COUNT(*) AS successful_runs, COUNT(DISTINCT query_id) AS query_runs "
                "FROM workflow_runs WHERE project_root = ? AND workflow_id = ? "
                "AND version = ? AND succeeded = 1",
                (canonical_root, workflow_id, version),
            ).fetchone()
            successful_runs = int(usage["successful_runs"])
            query_runs = int(usage["query_runs"])
            if successful_runs < min_successful_runs or query_runs < min_query_runs:
                raise ValueError(
                    f"Workflow promotion requires {min_successful_runs} successful runs "
                    f"across {min_query_runs} query runs; observed {successful_runs} "
                    f"successful runs across {query_runs} query runs"
                )
            self.db.execute(
                "UPDATE workflow_definitions SET status = 'promoted', promoted_at = ? "
                "WHERE project_root = ? AND workflow_id = ? AND version = ?",
                (time.time(), canonical_root, workflow_id, version),
            )
        return {"successful_runs": successful_runs, "query_runs": query_runs}

    def collect_unreferenced_artifacts(self, *, dry_run: bool = True) -> dict[str, object]:
        """List or explicitly delete content-addressed blobs with no stored reference."""
        referenced: set[str] = set()
        for query in (
            "SELECT payload FROM task_runs",
            "SELECT content FROM messages",
            "SELECT content FROM summaries",
        ):
            for row in self.db.execute(query):
                referenced.update(re.findall(r"(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])", row[0] or ""))

        candidates: list[tuple[str, str]] = []
        if os.path.isdir(self.artifact_dir):
            with os.scandir(self.artifact_dir) as shards:
                for shard in shards:
                    if not re.fullmatch(r"[0-9a-f]{2}", shard.name):
                        continue
                    if not shard.is_dir(follow_symlinks=False):
                        continue
                    with os.scandir(shard.path) as blobs:
                        for blob in blobs:
                            if not re.fullmatch(r"[0-9a-f]{62}", blob.name):
                                continue
                            if not blob.is_file(follow_symlinks=False):
                                continue
                            storage_key = shard.name + blob.name
                            if storage_key not in referenced:
                                candidates.append((storage_key, blob.path))

        candidate_keys = sorted(storage_key for storage_key, _path in candidates)
        deleted: list[str] = []
        if not dry_run:
            for storage_key, path in candidates:
                os.unlink(path)
                deleted.append(storage_key)
        return {
            "dry_run": dry_run,
            "candidates": candidate_keys,
            "deleted": deleted,
        }

    def save_task_run(
        self,
        session_id: str,
        run_id: str,
        project_root: str,
        payload: dict,
    ) -> None:
        """Persist a completed Task run for bounded recovery after restart."""
        self.save_task_runs([{
            "session_id": session_id,
            "run_id": run_id,
            "project_root": project_root,
            "payload": payload,
        }])

    def save_task_runs(self, runs: list[dict]) -> None:
        """Atomically persist one Task run and any updated recovery ancestors."""
        prepared = []
        for run in runs:
            session_id = run.get("session_id")
            run_id = run.get("run_id")
            project_root = run.get("project_root")
            payload = run.get("payload")
            if not session_id or not run_id or not project_root:
                raise ValueError("Task runs require session, run, and project IDs")
            if not isinstance(payload, dict) or payload.get("schema_version") != "1.0":
                raise ValueError("Unsupported Task run schema version")
            if payload.get("run_id") != run_id:
                raise ValueError("Task run payload ID does not match its key")
            prepared.append((
                run_id,
                session_id,
                os.path.realpath(os.path.abspath(project_root)),
                json.dumps(payload, ensure_ascii=True, sort_keys=True),
                time.time(),
            ))
        with self.db:
            self.db.executemany(
                "INSERT INTO task_runs (run_id, session_id, project_root, payload, updated_at) "
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT(run_id) DO UPDATE SET "
                "session_id = excluded.session_id, project_root = excluded.project_root, "
                "payload = excluded.payload, updated_at = excluded.updated_at",
                prepared,
            )

    def claim_task_idempotency(
        self,
        session_id: str,
        project_root: str,
        idempotency_key: str,
        request_hash: str,
        run_id: str,
    ) -> str | None:
        """Claim a Task request key, or return its existing run ID."""
        if not session_id or not run_id:
            raise ValueError("Task idempotency requires session and run IDs")
        if not idempotency_key or len(idempotency_key) > 128:
            raise ValueError("Task idempotency key must contain 1-128 characters")
        if not re.fullmatch(r"[0-9a-f]{64}", request_hash):
            raise ValueError("Task idempotency request hash must be SHA-256")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO task_idempotency "
                "(session_id, project_root, idempotency_key, request_hash, run_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    session_id, canonical_root, idempotency_key,
                    request_hash, run_id, time.time(),
                ),
            )
            row = self.db.execute(
                "SELECT request_hash, run_id FROM task_idempotency "
                "WHERE session_id = ? AND project_root = ? AND idempotency_key = ?",
                (session_id, canonical_root, idempotency_key),
            ).fetchone()
            if row["run_id"] != run_id:
                persisted_run = self.db.execute(
                    "SELECT 1 FROM task_runs WHERE run_id = ? AND session_id = ? "
                    "AND project_root = ?",
                    (row["run_id"], session_id, canonical_root),
                ).fetchone()
                if persisted_run is None:
                    self.db.execute(
                        "UPDATE task_idempotency SET request_hash = ?, run_id = ?, "
                        "created_at = ? WHERE session_id = ? AND project_root = ? "
                        "AND idempotency_key = ?",
                        (
                            request_hash, run_id, time.time(), session_id,
                            canonical_root, idempotency_key,
                        ),
                    )
                    return None
            if row["request_hash"] != request_hash:
                raise ValueError(
                    "Task idempotency key was already used for a different request"
                )
            return None if row["run_id"] == run_id else str(row["run_id"])

    def release_task_idempotency(
        self,
        session_id: str,
        project_root: str,
        idempotency_key: str,
        run_id: str,
    ) -> None:
        """Release a claim only if the corresponding run was not persisted."""
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "DELETE FROM task_idempotency WHERE session_id = ? "
                "AND project_root = ? AND idempotency_key = ? AND run_id = ? "
                "AND NOT EXISTS (SELECT 1 FROM task_runs WHERE run_id = ?)",
                (session_id, canonical_root, idempotency_key, run_id, run_id),
            )

    def get_task_run(
        self,
        run_id: str,
        project_root: str,
        session_id: str | None = None,
    ) -> dict | None:
        """Load a run only when its saved project and optional session match."""
        row = self.db.execute(
            "SELECT session_id, project_root, payload FROM task_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()
        if not row:
            return None
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        if row["project_root"] != canonical_root:
            return None
        if session_id is not None and row["session_id"] != session_id:
            return None
        payload = json.loads(row["payload"])
        if payload.get("schema_version") != "1.0" or payload.get("run_id") != run_id:
            return None
        return payload

    def save_process_task(
        self,
        session_id: str,
        project_root: str,
        task: dict,
    ) -> None:
        """Persist a process handle without storing its command or raw output."""
        if not session_id or not isinstance(task, dict):
            raise ValueError("Process tasks require a session and record")
        if task.get("schema_version") != "1.0":
            raise ValueError("Unsupported process task schema version")
        task_id = task.get("task_id")
        status = task.get("status")
        if not isinstance(task_id, str) or not task_id or len(task_id) > 64:
            raise ValueError("Process task ID must contain 1-64 characters")
        if status not in {
            "queued", "running", "awaiting_adoption", "completed", "failed", "timed_out",
            "cancel_requested", "cancelling", "cancelled", "cancel_failed",
            "orphaned",
        }:
            raise ValueError("Process task has an invalid status")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        payload = json.dumps(task, ensure_ascii=True, sort_keys=True)
        with self.db:
            self.db.execute(
                "INSERT INTO process_tasks "
                "(session_id, project_root, task_id, status, payload, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(session_id, project_root, task_id) DO UPDATE SET "
                "status = excluded.status, payload = excluded.payload, "
                "updated_at = excluded.updated_at",
                (session_id, canonical_root, task_id, status, payload, time.time()),
            )

    def claim_process_task(
        self,
        session_id: str,
        project_root: str,
        idempotency_key: str,
        request_hash: str,
        task: dict[str, Any],
    ) -> tuple[bool, dict[str, Any] | None]:
        """Persist a queued process before launch, or return its prior handle."""
        if (
            not idempotency_key
            or len(idempotency_key) > 128
            or not re.fullmatch(r"[0-9a-f]{64}", request_hash)
        ):
            raise ValueError("Invalid process-task idempotency claim")
        if task.get("status") != "queued":
            raise ValueError("Process-task claims must begin in queued state")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        payload = json.dumps(task, ensure_ascii=True, sort_keys=True)
        self.db.execute("BEGIN IMMEDIATE")
        try:
            existing = self.db.execute(
                "SELECT request_hash, task_id FROM process_task_idempotency "
                "WHERE session_id = ? AND project_root = ? AND idempotency_key = ?",
                (session_id, canonical_root, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["request_hash"] != request_hash:
                    raise ValueError(
                        "Process idempotency key was reused with different arguments"
                    )
                row = self.db.execute(
                    "SELECT payload FROM process_tasks WHERE session_id = ? "
                    "AND project_root = ? AND task_id = ?",
                    (session_id, canonical_root, existing["task_id"]),
                ).fetchone()
                self.db.rollback()
                if row is None:
                    raise ValueError(
                        "This tool call already launched a process whose record was forgotten; "
                        "refusing to launch it again"
                    )
                return False, json.loads(row["payload"])

            now = time.time()
            self.db.execute(
                "INSERT INTO process_task_idempotency "
                "(session_id, project_root, idempotency_key, request_hash, task_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    session_id, canonical_root, idempotency_key, request_hash,
                    task["task_id"], now,
                ),
            )
            self.db.execute(
                "INSERT INTO process_tasks "
                "(session_id, project_root, task_id, status, payload, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    session_id, canonical_root, task["task_id"], "queued",
                    payload, now,
                ),
            )
            self.db.commit()
            return True, dict(task)
        except Exception:
            self.db.rollback()
            raise

    def get_process_task_by_idempotency(
        self,
        session_id: str,
        project_root: str,
        idempotency_key: str,
        request_hash: str,
    ) -> dict[str, Any] | None:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        row = self.db.execute(
            "SELECT request_hash, task_id FROM process_task_idempotency "
            "WHERE session_id = ? AND project_root = ? AND idempotency_key = ?",
            (session_id, canonical_root, idempotency_key),
        ).fetchone()
        if row is None:
            return None
        if row["request_hash"] != request_hash:
            raise ValueError(
                "Process idempotency key was reused with different arguments"
            )
        task = self.get_process_task(session_id, canonical_root, row["task_id"])
        if task is None:
            raise ValueError(
                "This tool call already launched a process whose record was forgotten; "
                "refusing to launch it again"
            )
        return task

    def save_mcp_catalog_snapshot(
        self,
        project_root: str,
        server_name: str,
        snapshot: dict[str, Any],
    ) -> None:
        allowed_fields = {
            "schema_version", "server_identity", "protocol_generation",
            "catalog_revision", "capabilities", "instructions", "descriptors",
        }
        if (
            not isinstance(server_name, str)
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", server_name)
            or not isinstance(snapshot, dict)
            or set(snapshot) - allowed_fields
            or snapshot.get("schema_version") != "1.0"
        ):
            raise ValueError("Invalid MCP catalog snapshot envelope")
        identity = snapshot.get("server_identity")
        protocol = snapshot.get("protocol_generation")
        revision = snapshot.get("catalog_revision")
        capabilities = snapshot.get("capabilities", [])
        instructions = snapshot.get("instructions")
        descriptors = snapshot.get("descriptors")
        if (
            not isinstance(identity, str) or identity != server_name or len(identity) > 128
            or not isinstance(protocol, str) or not protocol or len(protocol) > 80
            or type(revision) is not int or revision < 1
            or not isinstance(capabilities, list) or len(capabilities) > 32
            or any(not isinstance(item, str) or len(item) > 80 for item in capabilities)
            or (instructions is not None and (
                not isinstance(instructions, str) or len(instructions) > 2_000
            ))
            or not isinstance(descriptors, list) or len(descriptors) > 500
        ):
            raise ValueError("MCP catalog snapshot metadata is invalid or oversized")

        clean_descriptors = []
        descriptor_fields = {"tool_name", "remote_name", "description", "input_schema"}
        for descriptor in descriptors:
            if not isinstance(descriptor, dict) or set(descriptor) - descriptor_fields:
                raise ValueError("MCP catalog descriptor contains unsupported fields")
            tool_name = descriptor.get("tool_name")
            remote_name = descriptor.get("remote_name")
            description = descriptor.get("description", "")
            input_schema = descriptor.get("input_schema")
            if (
                not isinstance(tool_name, str) or not tool_name or len(tool_name) > 128
                or not isinstance(remote_name, str) or not remote_name or len(remote_name) > 128
                or not isinstance(description, str) or len(description) > 2_000
                or not isinstance(input_schema, dict)
                or len(json.dumps(input_schema, ensure_ascii=True)) > 64_000
            ):
                raise ValueError("MCP catalog descriptor is invalid or oversized")
            clean_descriptors.append({
                "tool_name": tool_name,
                "remote_name": remote_name,
                "description": description,
                "input_schema": input_schema,
            })

        payload = {
            "schema_version": "1.0",
            "server_identity": identity,
            "protocol_generation": protocol,
            "catalog_revision": revision,
            "capabilities": sorted(set(capabilities)),
            "instructions": instructions,
            "descriptors": clean_descriptors,
        }
        encoded = json.dumps(payload, ensure_ascii=True, sort_keys=True)
        if len(encoded) > 2_000_000:
            raise ValueError("MCP catalog snapshot exceeds the 2 MiB limit")
        snapshot_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "INSERT INTO mcp_catalog_snapshots "
                "(project_root, server_name, protocol_generation, catalog_revision, "
                "snapshot_hash, payload, stale, last_error, fetched_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 0, NULL, ?) "
                "ON CONFLICT(project_root, server_name) DO UPDATE SET "
                "protocol_generation = excluded.protocol_generation, "
                "catalog_revision = excluded.catalog_revision, "
                "snapshot_hash = excluded.snapshot_hash, payload = excluded.payload, "
                "stale = 0, last_error = NULL, fetched_at = excluded.fetched_at",
                (
                    canonical_root, server_name, protocol, revision,
                    snapshot_hash, encoded, time.time(),
                ),
            )

    def get_mcp_catalog_snapshots(self, project_root: str) -> list[dict[str, Any]]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        rows = self.db.execute(
            "SELECT server_name, snapshot_hash, payload, stale, last_error, fetched_at "
            "FROM mcp_catalog_snapshots WHERE project_root = ? ORDER BY server_name",
            (canonical_root,),
        ).fetchall()
        snapshots = []
        for row in rows:
            encoded = row["payload"]
            if hashlib.sha256(encoded.encode("utf-8")).hexdigest() != row["snapshot_hash"]:
                continue
            try:
                snapshot = json.loads(encoded)
            except json.JSONDecodeError:
                continue
            if not isinstance(snapshot, dict) or snapshot.get("schema_version") != "1.0":
                continue
            snapshot.update({
                "server_name": row["server_name"],
                "stale": bool(row["stale"]),
                "last_error": row["last_error"],
                "fetched_at": float(row["fetched_at"]),
            })
            snapshots.append(snapshot)
        return snapshots

    def mark_mcp_catalog_stale(
        self,
        project_root: str,
        server_name: str,
        error_class: str | None = None,
    ) -> bool:
        safe_error = (
            error_class
            if isinstance(error_class, str)
            and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", error_class)
            else None
        )
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            cursor = self.db.execute(
                "UPDATE mcp_catalog_snapshots SET stale = 1, last_error = ? "
                "WHERE project_root = ? AND server_name = ?",
                (safe_error, canonical_root, server_name),
            )
        return cursor.rowcount > 0

    def mark_mcp_catalogs_stale(self, project_root: str) -> int:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            cursor = self.db.execute(
                "UPDATE mcp_catalog_snapshots SET stale = 1 "
                "WHERE project_root = ?",
                (canonical_root,),
            )
        return cursor.rowcount

    def claim_tool_execution(
        self,
        session_id: str,
        project_root: str,
        tool_use_id: str,
        tool_name: str,
        request_hash: str,
    ) -> str:
        if (
            not session_id
            or not tool_use_id
            or not tool_name
            or not re.fullmatch(r"[0-9a-f]{64}", request_hash)
        ):
            raise ValueError("Invalid tool execution journal claim")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self.db.execute(
                "SELECT tool_name, request_hash, state FROM tool_execution_journal "
                "WHERE session_id = ? AND project_root = ? AND tool_use_id = ?",
                (session_id, canonical_root, tool_use_id),
            ).fetchone()
            if row is not None:
                if row["tool_name"] != tool_name or row["request_hash"] != request_hash:
                    raise ValueError(
                        "Tool-call ID was reused with different tool arguments"
                    )
                self.db.rollback()
                return str(row["state"])
            now = time.time()
            self.db.execute(
                "INSERT INTO tool_execution_journal "
                "(session_id, project_root, tool_use_id, tool_name, request_hash, "
                "state, created_at, updated_at) VALUES (?, ?, ?, ?, ?, 'running', ?, ?)",
                (
                    session_id, canonical_root, tool_use_id, tool_name,
                    request_hash, now, now,
                ),
            )
            self.db.commit()
            return "claimed"
        except Exception:
            self.db.rollback()
            raise

    def finish_tool_execution(
        self,
        session_id: str,
        project_root: str,
        tool_use_id: str,
        state: str,
    ) -> None:
        if state not in {"completed", "uncertain"}:
            raise ValueError("Tool execution journal has an invalid terminal state")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "UPDATE tool_execution_journal SET state = ?, updated_at = ? "
                "WHERE session_id = ? AND project_root = ? AND tool_use_id = ? "
                "AND state = 'running'",
                (state, time.time(), session_id, canonical_root, tool_use_id),
            )

    def list_uncertain_tool_executions(
        self,
        session_id: str,
        project_root: str,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        bounded_limit = max(1, min(int(limit), 200))
        rows = self.db.execute(
            "SELECT tool_use_id, tool_name, state, created_at, updated_at "
            "FROM tool_execution_journal WHERE session_id = ? AND project_root = ? "
            "AND state IN ('running', 'uncertain') ORDER BY updated_at DESC LIMIT ?",
            (session_id, canonical_root, bounded_limit),
        ).fetchall()
        return [dict(row) for row in rows]

    def get_process_task(
        self,
        session_id: str,
        project_root: str,
        task_id: str,
    ) -> dict | None:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        row = self.db.execute(
            "SELECT payload FROM process_tasks "
            "WHERE session_id = ? AND project_root = ? AND task_id = ?",
            (session_id, canonical_root, task_id),
        ).fetchone()
        return json.loads(row["payload"]) if row else None

    def list_process_tasks(
        self,
        session_id: str,
        project_root: str,
        limit: int | None = 100,
    ) -> list[dict]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        if limit is None:
            rows = self.db.execute(
                "SELECT payload FROM process_tasks "
                "WHERE session_id = ? AND project_root = ? "
                "ORDER BY updated_at DESC",
                (session_id, canonical_root),
            ).fetchall()
        else:
            bounded_limit = max(1, min(int(limit), 500))
            rows = self.db.execute(
                "SELECT payload FROM process_tasks "
                "WHERE session_id = ? AND project_root = ? "
                "ORDER BY updated_at DESC LIMIT ?",
                (session_id, canonical_root, bounded_limit),
            ).fetchall()
        return [json.loads(row["payload"]) for row in rows]

    def list_descendant_process_tasks(
        self,
        parent_session_id: str,
        project_root: str,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        bounded_limit = max(1, min(int(limit), 500))
        rows = self.db.execute(
            "SELECT payload FROM process_tasks WHERE project_root = ? "
            "ORDER BY updated_at DESC LIMIT ?",
            (canonical_root, bounded_limit * 10),
        ).fetchall()
        descendants = []
        for row in rows:
            record = json.loads(row["payload"])
            chain = record.get("parent_session_chain") or []
            if parent_session_id in chain:
                descendants.append(record)
                if len(descendants) >= bounded_limit:
                    break
        return descendants

    def delete_process_task(
        self,
        session_id: str,
        project_root: str,
        task_id: str,
    ) -> None:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "DELETE FROM process_tasks "
                "WHERE session_id = ? AND project_root = ? AND task_id = ?",
                (session_id, canonical_root, task_id),
            )
            self.db.execute(
                "DELETE FROM process_events "
                "WHERE session_id = ? AND project_root = ? AND task_id = ?",
                (session_id, canonical_root, task_id),
            )

    def append_process_event(
        self,
        session_id: str,
        project_root: str,
        task_id: str,
        event: dict,
    ) -> int:
        if (
            not session_id
            or not task_id
            or not isinstance(event, dict)
            or event.get("type") != "monitor_output"
        ):
            raise ValueError("Monitor events require a session, task, and monitor_output payload")
        event_id = event.get("event_id")
        if not isinstance(event_id, str) or not event_id or len(event_id) > 160:
            raise ValueError("Monitor event ID must contain 1-160 characters")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        payload = json.dumps(event, ensure_ascii=True, sort_keys=True)
        with self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO process_events "
                "(session_id, project_root, task_id, event_id, payload, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (session_id, canonical_root, task_id, event_id, payload, time.time()),
            )
            row = self.db.execute(
                "SELECT id FROM process_events WHERE session_id = ? "
                "AND project_root = ? AND event_id = ?",
                (session_id, canonical_root, event_id),
            ).fetchone()
        return int(row["id"])

    def list_pending_process_events(
        self,
        session_id: str,
        project_root: str,
        *,
        after_id: int = 0,
        limit: int = 20,
    ) -> list[dict]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        bounded_limit = max(1, min(int(limit), 100))
        rows = self.db.execute(
            "SELECT id, payload FROM process_events WHERE session_id = ? "
            "AND project_root = ? AND id > ? ORDER BY id LIMIT ?",
            (session_id, canonical_root, max(0, int(after_id)), bounded_limit),
        ).fetchall()
        return [{"id": int(row["id"]), "event": json.loads(row["payload"])} for row in rows]

    def acknowledge_process_event(
        self,
        session_id: str,
        project_root: str,
        event_id: str,
    ) -> None:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            self.db.execute(
                "DELETE FROM process_events WHERE session_id = ? "
                "AND project_root = ? AND event_id = ?",
                (session_id, canonical_root, event_id),
            )

    def has_pending_process_event(
        self,
        session_id: str,
        project_root: str,
        event_id: str,
    ) -> bool:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        row = self.db.execute(
            "SELECT 1 FROM process_events WHERE session_id = ? "
            "AND project_root = ? AND event_id = ?",
            (session_id, canonical_root, event_id),
        ).fetchone()
        return row is not None

    def persist_process_wake(
        self,
        session_id: str,
        project_root: str,
        owner_agent_id: str | None,
        events: list[dict[str, Any]],
        prompt_builder: Callable[[list[dict[str, Any]]], str],
    ) -> dict[str, Any] | None:
        """Persist a wake prompt/receipt and acknowledge its source events atomically."""
        if not session_id or not events:
            raise ValueError("Process wakes require a session and at least one event")
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        event_ids = []
        event_sequences: dict[str, int | None] = {}
        for event in events:
            event_id = event.get("event_id") if isinstance(event, dict) else None
            if not isinstance(event_id, str) or not event_id or len(event_id) > 160:
                raise ValueError("Process wake events require stable event IDs")
            if event.get("session_id") not in (None, session_id):
                raise ValueError("Process wake event belongs to a different session")
            if event.get("owner_agent_id") != owner_agent_id:
                raise ValueError("Process wake event belongs to a different agent")
            source_session_id = event.get("origin_session_id") or session_id
            if not isinstance(source_session_id, str) or not source_session_id:
                raise ValueError("Process wake source session is invalid")
            event_ids.append(event_id)  # Collect event IDs
            sequence = event.get("sequence")
            if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 1:
                match = re.search(r":(?:output|completion):(\d+)$", event_id)
                sequence = int(match.group(1)) if match else None
            event_sequences[event_id] = sequence
        if len(set(event_ids)) != len(event_ids):
            raise ValueError("Process wake event IDs must be unique")

        self.db.execute("BEGIN IMMEDIATE")
        try:
            fresh_events = []
            for event in events:
                event_id = str(event["event_id"])
                task_id = str(event.get("task_id", ""))
                source_session_id = str(event.get("origin_session_id") or session_id)
                source_owner_agent_id = event.get(
                    "origin_agent_id", owner_agent_id,
                )
                event_type = event.get("type")
                if event_type not in {"monitor_output", "process_completed"}:
                    raise ValueError("Unsupported process wake event type")
                if event_type == "process_completed":
                    task_row = self.db.execute(
                        "SELECT payload FROM process_tasks WHERE session_id = ? "
                        "AND project_root = ? AND task_id = ?",
                        (source_session_id, canonical_root, task_id),
                    ).fetchone()
                    if task_row is None:
                        continue
                    task_record = json.loads(task_row["payload"])
                    if (
                        task_record.get("owner_agent_id") != source_owner_agent_id
                        or task_record.get("completion_event_id") != event_id
                        or task_record.get("completion_suppressed")
                    ):
                        continue
                sequence = event_sequences[event_id]
                if sequence is not None and task_id:
                    cursor = self.db.execute(
                        "SELECT high_water_sequence FROM process_wake_cursors "
                        "WHERE session_id = ? AND project_root = ? AND task_id = ?",
                        (session_id, canonical_root, task_id),
                    ).fetchone()
                    if cursor is not None and sequence <= int(cursor["high_water_sequence"]):
                        continue
                receipt = self.db.execute(
                    "SELECT 1 FROM process_wake_receipts WHERE session_id = ? "
                    "AND project_root = ? AND event_id = ?",
                    (session_id, canonical_root, event_id),
                ).fetchone()
                if receipt is None:
                    fresh_events.append(event)
            if not fresh_events:
                self.db.rollback()
                return None

            fresh_ids = sorted(str(event["event_id"]) for event in fresh_events)
            wake_id = "wake-" + hashlib.sha256(
                json.dumps(
                    [session_id, canonical_root, fresh_ids],
                    ensure_ascii=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest()
            prompt = prompt_builder(fresh_events)
            if not isinstance(prompt, str) or not prompt:
                raise ValueError("Process wake prompt must be non-empty text")
            now = time.time()
            wake_state = self._process_wake_state(
                session_id, canonical_root, owner_agent_id, now,
            )
            self.db.execute(
                "INSERT INTO process_wake_turns "
                "(wake_id, session_id, project_root, owner_agent_id, prompt, "
                "event_ids, state, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    wake_id, session_id, canonical_root, owner_agent_id, prompt,
                    json.dumps(fresh_ids), wake_state, now, now,
                ),
            )
            for event in fresh_events:
                event_id = str(event["event_id"])
                task_id = str(event.get("task_id", ""))
                self.db.execute(
                    "INSERT INTO process_wake_receipts "
                    "(session_id, project_root, event_id, wake_id, task_id, sequence, received_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        session_id, canonical_root, event_id, wake_id,
                        task_id or None, event_sequences[event_id], now,
                    ),
                )
                if event.get("type") == "monitor_output":
                    self.db.execute(
                        "DELETE FROM process_events WHERE session_id = ? "
                        "AND project_root = ? AND event_id = ?",
                        (source_session_id, canonical_root, event_id),
                    )
                elif event.get("type") == "process_completed" and task_id:
                    row = self.db.execute(
                        "SELECT payload FROM process_tasks WHERE session_id = ? "
                        "AND project_root = ? AND task_id = ?",
                        (source_session_id, canonical_root, task_id),
                    ).fetchone()
                    if row is not None:
                        record = json.loads(row["payload"])
                        if (
                            record.get("owner_agent_id") == source_owner_agent_id
                            and not record.get("completion_suppressed")
                        ):
                            record["completion_acknowledged"] = True
                            self.db.execute(
                                "UPDATE process_tasks SET payload = ?, updated_at = ? "
                                "WHERE session_id = ? AND project_root = ? AND task_id = ?",
                                (
                                    json.dumps(record, ensure_ascii=True, sort_keys=True),
                                    now, source_session_id, canonical_root, task_id,
                                ),
                            )
            task_ids = {
                str(event.get("task_id", ""))
                for event in fresh_events
                if event_sequences[str(event["event_id"])] is not None
                and event.get("task_id")
            }
            for task_id in task_ids:
                cursor = self.db.execute(
                    "SELECT high_water_sequence FROM process_wake_cursors "
                    "WHERE session_id = ? AND project_root = ? AND task_id = ?",
                    (session_id, canonical_root, task_id),
                ).fetchone()
                high_water = int(cursor["high_water_sequence"]) if cursor else 0
                while self.db.execute(
                    "SELECT 1 FROM process_wake_receipts WHERE session_id = ? "
                    "AND project_root = ? AND task_id = ? AND sequence = ?",
                    (session_id, canonical_root, task_id, high_water + 1),
                ).fetchone():
                    high_water += 1
                if cursor is not None or high_water:
                    self.db.execute(
                        "INSERT INTO process_wake_cursors "
                        "(session_id, project_root, task_id, high_water_sequence) "
                        "VALUES (?, ?, ?, ?) ON CONFLICT(session_id, project_root, task_id) "
                        "DO UPDATE SET high_water_sequence = excluded.high_water_sequence",
                        (session_id, canonical_root, task_id, high_water),
                    )
                    self.db.execute(
                        "DELETE FROM process_wake_receipts WHERE session_id = ? "
                        "AND project_root = ? AND task_id = ? AND sequence <= ?",
                        (session_id, canonical_root, task_id, high_water),
                    )
            self.db.commit()
            return {
                "wake_id": wake_id,
                "session_id": session_id,
                "project_root": canonical_root,
                "owner_agent_id": owner_agent_id,
                "prompt": prompt,
                "event_ids": fresh_ids,
                "state": wake_state,
                "created_at": now,
                "updated_at": now,
            }
        except Exception:
            self.db.rollback()
            raise

    def _process_wake_state(
        self,
        session_id: str,
        project_root: str,
        owner_agent_id: str | None,
        now: float,
    ) -> str:
        count = self.db.execute(
            "SELECT COUNT(*) FROM process_wake_turns WHERE session_id = ? "
            "AND project_root = ? AND owner_agent_id IS ? AND created_at >= ?",
            (
                session_id, project_root, owner_agent_id,
                now - PROCESS_WAKE_WINDOW_SECONDS,
            ),
        ).fetchone()[0]
        return "deferred" if count >= PROCESS_WAKE_MAX_PER_WINDOW else "queued"

    def set_process_wake_state(self, wake_id: str, state: str) -> None:
        if state not in {
            "queued", "running", "completed", "interrupted", "deferred",
            "suppressed", "unclaimed",
        }:
            raise ValueError("Process wake has an invalid state")
        with self.db:
            self.db.execute(
                "UPDATE process_wake_turns SET state = ?, updated_at = ? "
                "WHERE wake_id = ?",
                (state, time.time(), wake_id),
            )

    def claim_process_wake(self, wake_id: str) -> bool:
        with self.db:
            cursor = self.db.execute(
                "UPDATE process_wake_turns SET state = 'running', updated_at = ? "
                "WHERE wake_id = ? AND state = 'queued'",
                (time.time(), wake_id),
            )
        return cursor.rowcount == 1

    def suppress_process_wakes_for_task(
        self,
        session_id: str,
        project_root: str,
        task_id: str,
    ) -> int:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        prefix = task_id + ":"
        with self.db:
            rows = self.db.execute(
                "SELECT wake_id, event_ids FROM process_wake_turns "
                "WHERE session_id = ? AND project_root = ? "
                "AND state IN ('queued', 'deferred')",
                (session_id, canonical_root),
            ).fetchall()
            wake_ids = [
                row["wake_id"]
                for row in rows
                if any(
                    str(event_id).startswith(prefix)
                    for event_id in json.loads(row["event_ids"])
                )
            ]
            for wake_id in wake_ids:
                self.db.execute(
                    "UPDATE process_wake_turns SET state = 'suppressed', updated_at = ? "
                    "WHERE wake_id = ? AND state IN ('queued', 'deferred')",
                    (time.time(), wake_id),
                )
        return len(wake_ids)

    def interrupt_unfinished_process_wakes(
        self,
        session_id: str,
        project_root: str,
    ) -> int:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            cursor = self.db.execute(
                "UPDATE process_wake_turns SET state = 'interrupted', updated_at = ? "
                "WHERE session_id = ? AND project_root = ? "
                "AND state IN ('queued', 'running')",
                (time.time(), session_id, canonical_root),
            )
        return cursor.rowcount

    def list_process_wake_turns(
        self,
        session_id: str,
        project_root: str,
        *,
        states: tuple[str, ...] = (
            "queued", "running", "interrupted", "deferred", "unclaimed",
        ),
    ) -> list[dict[str, Any]]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        if not states:
            return []
        placeholders = ",".join("?" for _ in states)
        rows = self.db.execute(
            "SELECT * FROM process_wake_turns WHERE session_id = ? "
            "AND project_root = ? AND state IN (" + placeholders + ") "
            "ORDER BY created_at",
            (session_id, canonical_root, *states),
        ).fetchall()
        return [
            {**dict(row), "event_ids": json.loads(row["event_ids"])}
            for row in rows
        ]

    def persist_unclaimed_process_wake(
        self,
        session_id: str,
        project_root: str,
        owner_agent_id: str | None,
        event: dict[str, Any],
    ) -> dict[str, Any] | None:
        wake = self.persist_process_wake(
            session_id,
            project_root,
            owner_agent_id,
            [event],
            lambda fresh: (
                "[Unclaimed process event. No wakeable ancestor was available.]\n"
                + json.dumps(fresh[0], ensure_ascii=True, sort_keys=True)
            ),
        )
        if wake is None:
            return None
        self.set_process_wake_state(wake["wake_id"], "unclaimed")
        wake["state"] = "unclaimed"
        return wake

    def get_process_wake_cursor(
        self,
        session_id: str,
        project_root: str,
        task_id: str,
    ) -> int:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        row = self.db.execute(
            "SELECT high_water_sequence FROM process_wake_cursors WHERE session_id = ? "
            "AND project_root = ? AND task_id = ?",
            (session_id, canonical_root, task_id),
        ).fetchone()
        return int(row["high_water_sequence"]) if row else 0

    def delete_process_events_for_task(
        self,
        session_id: str,
        project_root: str,
        task_id: str,
    ) -> list[str]:
        canonical_root = os.path.realpath(os.path.abspath(project_root))
        with self.db:
            rows = self.db.execute(
                "SELECT event_id FROM process_events WHERE session_id = ? "
                "AND project_root = ? AND task_id = ?",
                (session_id, canonical_root, task_id),
            ).fetchall()
            self.db.execute(
                "DELETE FROM process_events WHERE session_id = ? "
                "AND project_root = ? AND task_id = ?",
                (session_id, canonical_root, task_id),
            )
        return [str(row["event_id"]) for row in rows]

    # ── View assembly (the "projection") ───────────────────────────────

    def get_view(
        self,
        session_id: str,
        budget_tokens: int = 40_000,
        fresh_tail: int = 64,
    ) -> list[dict]:
        """Assemble the active view for the next API call.

        Returns a list of view entries in conversation order:
          1. Plan (if exists) as a system_plan entry
          2. Root summary (if exists) as a system_summary entry
          3. Fresh tail (last N messages verbatim)

        Messages older than the fresh tail are NOT included — but they
        remain in the store and are recoverable via expand() or search().
        """
        view: list[dict] = []

        plan = self.get_plan(session_id)
        if plan:
            view.append({
                "type": "system_plan",
                "content": self._format_plan(plan),
            })

        root = self.get_root_summary(session_id)
        if root:
            view.append({
                "type": "system_summary",
                "summary_id": root["id"],
                "depth": root["depth"],
                "content": root["content"],
            })

        tail = self.db.execute(
            "SELECT * FROM messages WHERE session_id = ? "
            "ORDER BY id DESC LIMIT ?",
            (session_id, fresh_tail),
        ).fetchall()
        for row in reversed(tail):
            view.append({
                "type": "message",
                "role": row["role"],
                "content": row["content"],
                "tool_calls": (
                    json.loads(row["tool_calls"])
                    if row["tool_calls"] else None
                ),
                "tool_use_id": row["tool_use_id"],
                "id": row["id"],
            })

        return view

    def get_active_view_messages(
        self,
        session_id: str,
        budget_tokens: int = 40_000,
        fresh_tail: int = 64,
    ) -> list | None:
        """Project a summary plus a bounded, recent transcript into messages.

        Returns None until a summary exists, leaving initial history handling
        to query.py's normal automatic compaction. Summary sources remain in
        the append-only log and can still be expanded independently.
        """
        from messages import (
            AssistantMessage, SystemMessage, ToolResultMessage, ToolUseBlock,
            UserMessage,
        )

        root = self.get_root_summary(session_id)
        if root is None:
            return None

        budget = max(1, int(budget_tokens))
        summary_content = root["content"]
        summary_budget = max(0, budget - 12)
        summary_limit = summary_budget * 4
        if len(summary_content) > summary_limit:
            summary_content = summary_content[:summary_limit] + "\n[summary clipped in active view]"
        boundary = SystemMessage(subtype="compact_boundary", content="Conversation compacted")
        summary = UserMessage(content=summary_content, is_compact_summary=True)
        used_tokens = 12 + (len(summary_content) + 3) // 4
        remaining = max(0, budget - used_tokens)

        covered_ids = self._summary_source_message_ids(root["id"])
        last_covered_id = max(covered_ids, default=0)
        rows = self.db.execute(
            "SELECT * FROM messages WHERE session_id = ? AND id > ? "
            "ORDER BY id ASC",
            (session_id, last_covered_id),
        ).fetchall()

        groups: list[list[sqlite3.Row]] = []
        current: list[sqlite3.Row] = []
        for row in rows:
            if row["role"] == "user" and current:
                groups.append(current)
                current = []
            current.append(row)
        if current:
            groups.append(current)

        selected_groups: list[list[sqlite3.Row]] = []
        selected_count = 0
        for group in reversed(groups):
            if fresh_tail > 0 and selected_count >= fresh_tail:
                break
            group_tokens = sum(
                max(1, (len(row["content"]) + 3) // 4)
                + ((len(row["tool_calls"] or "") + 3) // 4)
                for row in group
            )
            if selected_groups and group_tokens > remaining:
                break
            selected_groups.append(group)
            selected_count += len(group)
            remaining = max(0, remaining - group_tokens)

        recent_rows = [row for group in reversed(selected_groups) for row in group]
        active_messages: list = [boundary, summary]
        for row in recent_rows:
            if row["role"] == "user":
                message = UserMessage(content=row["content"])
            elif row["role"] == "assistant":
                calls = json.loads(row["tool_calls"]) if row["tool_calls"] else []
                message = AssistantMessage(
                    content=row["content"] or None,
                    tool_calls=[ToolUseBlock(
                        id=call["id"], name=call["name"], input=call["input"],
                    ) for call in calls],
                )
            elif row["role"] == "tool":
                message = ToolResultMessage(
                    tool_use_id=row["tool_use_id"] or "",
                    content=row["content"],
                )
            else:
                continue
            message._store_message_id = row["id"]
            active_messages.append(message)
        return active_messages

    def _summary_source_message_ids(self, summary_id: int) -> set[int]:
        summary = self.get_summary(summary_id)
        if summary is None:
            return set()
        message_ids = set(json.loads(summary["source_msg_ids"] or "[]"))
        for parent_id in json.loads(summary["source_summary_ids"] or "[]"):
            message_ids.update(self._summary_source_message_ids(parent_id))
        return message_ids

    def _format_plan(self, plan: dict) -> str:
        lines = [f"## Current Plan — {plan['objective']}"]
        in_progress = [
            i for i in plan["items"] if i.get("status") == "in_progress"
        ]
        done = [i for i in plan["items"] if i.get("status") == "completed"]
        pending = [i for i in plan["items"] if i.get("status") == "pending"]

        for item in done:
            lines.append(f"[DONE] {item['content']}")
        for item in in_progress:
            lines.append(f"[IN_PROGRESS] {item['content']}")
        for item in pending:
            lines.append(f"[PENDING] {item['content']}")

        if plan.get("focus"):
            lines.append(f"\nCurrent focus: {plan['focus']}")

        total = len(plan["items"])
        done_count = len(done)
        lines.append(f"\n({done_count}/{total} completed)")
        return "\n".join(lines)

    def close(self) -> None:
        self.db.close()