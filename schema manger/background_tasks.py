"""Session-owned background process handles and bounded output capture."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import signal
import subprocess
import time
from pathlib import Path
from typing import Any, Callable
from datetime import datetime, timezone

import websockets

from state import generate_task_id


DEFAULT_TASK_TIMEOUT_MS = 120_000
MAX_TASK_TIMEOUT_MS = 600_000
MAX_MONITOR_TIMEOUT_MS = 1_800_000
DEFAULT_TASK_RETENTION_DAYS = 30
MAX_TASK_RETENTION_DAYS = 3_650
MAX_TASK_OUTPUT_BYTES = 50 * 1024 * 1024
MAX_SESSION_TASK_OUTPUT_BYTES = 200 * 1024 * 1024
MAX_CHILD_BACKGROUND_TASKS = 6
MAX_CHILD_BACKGROUND_TIMEOUT_MS = 120_000
MAX_CHILD_BACKGROUND_OUTPUT_BYTES = 10 * 1024 * 1024
CHILD_HANDLE_ADOPTION_GRACE_SECONDS = 120
MAX_TASK_AGENT_DEPTH = 1
MAX_MONITOR_EVENT_BYTES = 8 * 1024
MAX_MONITOR_FRAME_BYTES = 1024 * 1024
MAX_MONITOR_EVENTS_PER_SECOND = 20
MAX_MONITOR_EVENT_DELIVERY_BATCH = 20
MAX_ACTIVE_TASKS = 8


def process_tool_idempotency_key(context: Any, operation: str) -> str | None:
    from tool import current_tool_use_id

    tool_use_id = current_tool_use_id.get() or getattr(context, "tool_use_id", None)
    tracking = getattr(context, "query_tracking", None) or {}
    turn_id = tracking.get("chainId")
    session_id = getattr(context, "session_id", None)
    if not tool_use_id or not turn_id or not session_id:
        return None
    identity = [
        session_id,
        getattr(context, "agent_id", None),
        str(turn_id),
        str(tool_use_id),
        operation,
    ]
    return hashlib.sha256(
        json.dumps(identity, ensure_ascii=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _remote_task_expiry(remote_task: Any) -> float | None:
    ttl_ms = getattr(remote_task, "ttl_ms", getattr(remote_task, "ttl", None))
    if not isinstance(ttl_ms, int):
        return None
    created_at = getattr(remote_task, "created_at", getattr(remote_task, "createdAt", None))
    if isinstance(created_at, str):
        try:
            created_at = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        except ValueError:
            created_at = None
    if isinstance(created_at, datetime):
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)
        created_at_seconds = created_at.timestamp()
    else:
        created_at_seconds = time.time()
    return created_at_seconds + max(0, ttl_ms) / 1000


class BackgroundTaskError(ValueError):
    """A task request cannot be run or controlled in this context."""


class BackgroundTaskManager:
    """Own subprocesses for one session and persist their inspectable records."""

    def __init__(
        self,
        store: Any,
        session_id: str,
        project_root: str,
        *,
        owner_agent_id: str | None = None,
        parent_agent_id: str | None = None,
        parent_session_id: str | None = None,
        parent_session_chain: list[str] | None = None,
        owner_chain: list[str] | None = None,
        task_run_id: str | None = None,
        creating_turn_id: str | None = None,
        policy_id: str | None = None,
        on_complete: Callable[[dict[str, Any]], None] | None = None,
        on_monitor_event: Callable[[dict[str, Any]], None] | None = None,
        max_active: int = MAX_ACTIVE_TASKS,
        max_output_bytes: int = MAX_TASK_OUTPUT_BYTES,
        max_session_output_bytes: int = MAX_SESSION_TASK_OUTPUT_BYTES,
        max_task_timeout_ms: int = MAX_TASK_TIMEOUT_MS,
        require_sandboxed_start: bool = False,
    ) -> None:
        if not session_id:
            raise ValueError("Background tasks require a session ID")
        self.store = store
        self.session_id = session_id
        self.project_root = os.path.realpath(os.path.abspath(project_root))
        self.owner_agent_id = owner_agent_id
        self.parent_agent_id = parent_agent_id
        self.parent_session_id = parent_session_id
        self.parent_session_chain = list(parent_session_chain or [])
        self.owner_chain = list(owner_chain or [])
        self.task_run_id = task_run_id
        self.creating_turn_id = creating_turn_id
        self.policy_id = policy_id
        self.on_complete = on_complete
        self.on_monitor_event = on_monitor_event
        self.max_active = max_active
        self.max_output_bytes = max_output_bytes
        self.max_session_output_bytes = max_session_output_bytes
        self.max_task_timeout_ms = max_task_timeout_ms
        self.require_sandboxed_start = require_sandboxed_start
        self._records: dict[str, dict[str, Any]] = {}
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        self._watchers: dict[str, asyncio.Task] = {}
        self._monitor_stops: dict[str, asyncio.Event] = {}
        self._output_callbacks: dict[str, Callable[[dict[str, Any]], None]] = {}
        self._output_event_stats: dict[str, list[float | int]] = {}
        self._pending_output_reservations: dict[str, int] = {}
        self._cancel_requested: set[str] = set()
        self._cancel_causes: dict[str, str] = {}
        self._cancel_locks: dict[str, asyncio.Lock] = {}
        self._remote_task_callbacks: dict[str, dict[str, Any]] = {}
        self._remote_cancel_failed: set[str] = set()
        self._sandbox_workspaces: dict[str, Any] = {}
        self._adoption_watchers: dict[str, asyncio.Task] = {}
        self._monitor_event_cursor = 0
        self._monitor_event_page: set[str] = set()
        self._closed = False
        self._load_records()
        self.prune_expired()
        self._replay_monitor_events()

    def _load_records(self) -> None:
        for record in self.store.list_process_tasks(
            self.session_id, self.project_root, limit=None,
        ):
            task_id = str(record.get("task_id", ""))
            if not task_id:
                continue
            loaded = dict(record)
            if loaded.get("status") in {
                "queued", "running", "awaiting_adoption",
                "cancel_requested", "cancelling",
                "cancel_failed",
            }:
                if loaded.get("type") == "remote_mcp" and loaded.get("remote_task_id"):
                    expires_at = loaded.get("remote_expires_at")
                    expired = (
                        isinstance(expires_at, (int, float))
                        and time.time() >= expires_at
                    )
                    loaded.update(
                        status="orphaned",
                        error=(
                            "Remote MCP task retention expired before restart recovery."
                            if expired else
                            "Remote MCP task is awaiting reconnection for status recovery."
                        ),
                        terminal_cause="crash",
                        ended_at=time.time() if expired else None,
                        remote_recoverable=not expired,
                    )
                else:
                    loaded.update(
                        status="orphaned",
                        error="Process ownership could not be verified after restart.",
                        terminal_cause="crash",
                        ended_at=time.time(),
                    )
                self.store.save_process_task(
                    self.session_id, self.project_root, loaded,
                )
            self._records[task_id] = loaded
            if (
                loaded.get("status") in {
                    "completed", "failed", "timed_out", "cancelled",
                }
                and not loaded.get("completion_acknowledged")
                and not loaded.get("completion_suppressed")
                and loaded.get("background_visible", True)
                and loaded.get("notify_completion", True)
                and self.on_complete is not None
            ):
                asyncio.get_running_loop().call_soon(self._notify_completion, loaded)

    def _output_directory(self) -> str:
        store_path = getattr(self.store, "path", None)
        if not isinstance(store_path, str) or not store_path:
            raise BackgroundTaskError("Background tasks require a persistent Store")
        session_key = hashlib.sha256(self.session_id.encode("utf-8")).hexdigest()[:24]
        directory = f"{store_path}.processes/{session_key}"
        os.makedirs(directory, mode=0o700, exist_ok=True)
        try:
            os.chmod(os.path.dirname(directory), 0o700)
            os.chmod(directory, 0o700)
        except OSError:
            pass
        return directory

    def _save(self, record: dict[str, Any]) -> None:
        self._records[record["task_id"]] = record
        self.store.save_process_task(
            self.session_id, self.project_root, record,
        )

    @staticmethod
    def _set_completion_identity(record: dict[str, Any]) -> None:
        sequence = max(
            int(record.get("event_sequence", 0)),
            int(record.get("output_event_sequence", 0)),
        ) + 1
        record["event_sequence"] = sequence
        record["completion_sequence"] = sequence
        record["completion_event_id"] = (
            f"{record['task_id']}:completion:{sequence}"
        )

    def _deliver_monitor_event(self, event: dict[str, Any]) -> bool:
        if self.on_monitor_event is None:
            return False
        try:
            self.on_monitor_event(event)
            return True
        except Exception:
            return False

    def _replay_monitor_events(self) -> None:
        if (
            self._closed
            or self.on_monitor_event is None
            or self._monitor_event_page
        ):
            return
        try:
            rows = self.store.list_pending_process_events(
                self.session_id,
                self.project_root,
                after_id=self._monitor_event_cursor,
                limit=MAX_MONITOR_EVENT_DELIVERY_BATCH,
            )
        except (AttributeError, OSError, ValueError):
            return
        for row in rows:
            event = row.get("event")
            if not isinstance(event, dict) or not self._deliver_monitor_event(event):
                break
            self._monitor_event_cursor = int(row["id"])
            self._monitor_event_page.add(str(event["event_id"]))

    def acknowledge_monitor_event(self, event_id: str) -> None:
        if not event_id:
            return
        self.store.acknowledge_process_event(
            self.session_id, self.project_root, event_id,
        )
        self._monitor_event_page.discard(event_id)
        if not self._monitor_event_page:
            self._replay_monitor_events()

    def _session_output_bytes(self) -> int:
        total = sum(self._pending_output_reservations.values())
        for record in self._records.values():
            if record.get("status") in {
                "queued", "running", "awaiting_adoption",
                "cancel_requested", "cancelling",
                "cancel_failed",
            }:
                total += int(record.get("output_limit", self.max_output_bytes))
                continue
            try:
                total += os.path.getsize(record.get("output_file", ""))
            except OSError:
                continue
        return total

    @staticmethod
    def _retention_days() -> int:
        raw = os.environ.get("AGENT_BACKGROUND_TASK_RETENTION_DAYS")
        if raw is None:
            return DEFAULT_TASK_RETENTION_DAYS
        try:
            return max(0, min(int(raw), MAX_TASK_RETENTION_DAYS))
        except ValueError:
            return DEFAULT_TASK_RETENTION_DAYS

    def prune_expired(self, *, now: float | None = None) -> int:
        retention_days = self._retention_days()
        if retention_days == 0:
            return 0
        cutoff = (time.time() if now is None else now) - retention_days * 86_400
        expired = [
            task_id
            for task_id, record in self._records.items()
            if record.get("status") in {
                "completed", "failed", "timed_out", "cancelled", "orphaned",
            }
            and record.get("completion_acknowledged") is True
            and isinstance(record.get("ended_at"), (int, float))
            and record["ended_at"] <= cutoff
        ]
        for task_id in expired:
            record = self._records.get(task_id, {})
            self.forget(
                task_id,
                owner_agent_id=record.get("owner_agent_id"),
                delete_output=True,
            )
        return len(expired)

    def _reserve_output(self, task_id: str) -> int:
        remaining = self.max_session_output_bytes - self._session_output_bytes()
        if remaining <= 0:
            raise BackgroundTaskError(
                "Background task output quota is full; forget completed tasks to free space.",
            )
        limit = min(self.max_output_bytes, remaining)
        self._pending_output_reservations[task_id] = limit
        return limit

    @staticmethod
    def _public_record(record: dict[str, Any]) -> dict[str, Any]:
        fields = (
            "task_id", "type", "status", "description", "owner_agent_id",
            "parent_agent_id", "owner_chain", "creating_turn_id", "policy_id",
            "parent_session_id", "parent_session_chain", "task_run_id",
            "pid", "started_at", "ended_at", "deadline", "exit_code",
            "error", "output_file", "output_bytes", "output_truncated",
            "completion_event_id", "completion_delivered",
            "completion_acknowledged", "terminal_cause", "sandboxed",
            "adoption_allowed", "awaiting_adoption", "adopted_by_agent_id",
            "adopted", "adoption_deadline", "adopted_at",
        )
        return {key: record.get(key) for key in fields}

    async def start(
        self,
        command: str,
        *,
        timeout_ms: int | None = None,
        description: str | None = None,
        owner_agent_id: str | None = None,
        task_type: str = "local_bash",
        on_output: Callable[[dict[str, Any]], None] | None = None,
        background_visible: bool = True,
        notify_completion: bool = True,
        idempotency_key: str | None = None,
        policy_id: str | None = None,
        sandbox_root: str | None = None,
        sandbox_workspace: Any = None,
        allow_adoption: bool = False,
    ) -> dict[str, Any]:
        if self._closed:
            raise BackgroundTaskError("This task manager is shutting down")
        self.prune_expired()
        if not isinstance(command, str) or not command.strip():
            raise BackgroundTaskError("Background command must not be empty")
        if task_type not in {"local_bash", "monitor"}:
            raise BackgroundTaskError("Unsupported background task type")
        timeout = timeout_ms or DEFAULT_TASK_TIMEOUT_MS
        timeout_limit = (
            MAX_MONITOR_TIMEOUT_MS
            if task_type == "monitor"
            else min(MAX_TASK_TIMEOUT_MS, self.max_task_timeout_ms)
        )
        if sandbox_root is not None and task_type != "local_bash":
            raise BackgroundTaskError("Only sandboxed Bash may use a Task workspace")
        if self.require_sandboxed_start and (
            sandbox_root is None or not allow_adoption
        ):
            raise BackgroundTaskError(
                "Task workers may launch background handles only from an explicitly "
                "adoption-enabled sandboxed Bash Task",
            )
        if allow_adoption and sandbox_root is None:
            raise BackgroundTaskError("Handle adoption requires sandboxed Bash")
        if not isinstance(timeout, int) or timeout < 1 or timeout > timeout_limit:
            raise BackgroundTaskError(
                f"Background timeout must be between 1 and {timeout_limit} ms",
            )
        if owner_agent_id is None:
            owner_agent_id = self.owner_agent_id
        request_hash = hashlib.sha256(json.dumps(
            [
                task_type, command, timeout, description, owner_agent_id,
                background_visible, notify_completion, policy_id or self.policy_id,
                sandbox_root is not None, allow_adoption,
            ],
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode("utf-8")).hexdigest()
        if idempotency_key:
            find_process = getattr(self.store, "get_process_task_by_idempotency", None)
            if callable(find_process):
                try:
                    existing = find_process(
                        self.session_id, self.project_root,
                        idempotency_key, request_hash,
                    )
                except ValueError as error:
                    raise BackgroundTaskError(str(error)) from error
                if existing is not None:
                    self._records[existing["task_id"]] = existing
                    return self._public_record(existing)
        active_count = sum(
            record.get("status") in {
                "queued", "running", "awaiting_adoption",
                "cancel_requested", "cancelling",
                "cancel_failed",
            }
            for record in self._records.values()
        )
        if active_count >= self.max_active:
            raise BackgroundTaskError(
                f"This session already has {self.max_active} active background tasks",
            )
        task_id = generate_task_id(task_type)
        output_limit = self._reserve_output(task_id)
        output_file = os.path.join(self._output_directory(), f"{task_id}.log")
        started = time.time()
        timeout_seconds = timeout / 1000
        owner = owner_agent_id
        record: dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": task_id,
            "type": task_type,
            "session_id": self.session_id,
            "project_root": self.project_root,
            "status": "queued",
            "description": (description or "Background shell command").strip()[:300],
            "owner_agent_id": owner,
            "parent_agent_id": self.parent_agent_id,
            "parent_session_id": self.parent_session_id,
            "parent_session_chain": self.parent_session_chain,
            "owner_chain": self.owner_chain,
            "task_run_id": self.task_run_id,
            "creating_turn_id": self.creating_turn_id,
            "policy_id": policy_id or self.policy_id,
            "idempotency_key": idempotency_key,
            "pid": None,
            "process_started_at": None,
            "started_at": started,
            "ended_at": None,
            "deadline": None,
            "exit_code": None,
            "error": None,
            "output_file": output_file,
            "output_limit": output_limit,
            "output_bytes": 0,
            "output_truncated": False,
            "event_sequence": 0,
            "output_event_sequence": 0,
            "completion_event_id": f"{task_id}:completed",
            "completion_delivered": False,
            "completion_acknowledged": False,
            "completion_suppressed": False,
            "terminal_cause": None,
            "background_visible": background_visible,
            "notify_completion": notify_completion,
            "sandboxed": sandbox_root is not None,
            "adoption_allowed": allow_adoption,
            "awaiting_adoption": False,
            "adopted": False,
            "adopted_by_agent_id": None,
            "adoption_deadline": None,
        }
        if idempotency_key:
            claim_process = getattr(self.store, "claim_process_task", None)
            if not callable(claim_process):
                self._pending_output_reservations.pop(task_id, None)
                raise BackgroundTaskError(
                    "Idempotent process starts require a persistent Store claim API",
                )
            try:
                claimed, existing = claim_process(
                    self.session_id,
                    self.project_root,
                    idempotency_key,
                    request_hash,
                    record,
                )
            except Exception:
                self._pending_output_reservations.pop(task_id, None)
                raise
            if not claimed:
                self._pending_output_reservations.pop(task_id, None)
                if existing is None:
                    raise BackgroundTaskError("Existing idempotent process record is unavailable")
                self._records[existing["task_id"]] = existing
                return self._public_record(existing)
            self._records[task_id] = record
        else:
            self._save(record)

        try:
            output_fd = os.open(output_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(output_fd)
        except OSError as error:
            record.update(
                status="failed",
                ended_at=time.time(),
                error=f"Could not create background output file: {type(error).__name__}.",
                terminal_cause="crash",
            )
            self._save(record)
            self._pending_output_reservations.pop(task_id, None)
            raise BackgroundTaskError("Could not create background output file") from error

        process_options: dict[str, Any] = {}
        if os.name == "nt":
            process_options["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        try:
            if sandbox_root is not None:
                from os_sandbox import build_task_sandbox_command

                process = await asyncio.create_subprocess_exec(
                    *build_task_sandbox_command(sandbox_root, command),
                    cwd=self.project_root,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                    start_new_session=(os.name == "posix"),
                    **process_options,
                )
            else:
                process = await asyncio.create_subprocess_shell(
                    command,
                    cwd=self.project_root,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.STDOUT,
                    start_new_session=(os.name == "posix"),
                    **process_options,
                )
        except (OSError, RuntimeError, ValueError) as error:
            self._pending_output_reservations.pop(task_id, None)
            record.update(
                status="failed",
                ended_at=time.time(),
                error=f"Could not start background command: {type(error).__name__}.",
                terminal_cause="crash",
            )
            self._save(record)
            try:
                os.unlink(output_file)
            except OSError:
                pass
            raise BackgroundTaskError(f"Could not start background command: {error}") from error

        record.update(
            status="running",
            pid=process.pid,
            process_started_at=time.time(),
            deadline=time.time() + timeout_seconds,
        )
        if sandbox_workspace is not None:
            self._sandbox_workspaces[task_id] = sandbox_workspace
        try:
            self._save(record)
        except Exception:
            self._pending_output_reservations.pop(task_id, None)
            await self._terminate(process)
            try:
                os.unlink(output_file)
            except OSError:
                pass
            raise
        self._pending_output_reservations.pop(task_id, None)

        self._processes[task_id] = process
        if on_output is not None:
            self._output_callbacks[task_id] = on_output
            self._output_event_stats[task_id] = [time.monotonic(), 0, 0]
        self._watchers[task_id] = asyncio.create_task(
            self._watch(task_id, process, timeout_seconds),
            name=f"background-task-{task_id}",
        )
        return self._public_record(record)

    async def start_websocket_monitor(
        self,
        url: str,
        *,
        resolved_host: str,
        port: int,
        hostname: str,
        timeout_ms: int,
        description: str | None = None,
        owner_agent_id: str | None = None,
        on_output: Callable[[dict[str, Any]], None] | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        if self._closed:
            raise BackgroundTaskError("This task manager is shutting down")
        self.prune_expired()
        if not isinstance(timeout_ms, int) or not 1 <= timeout_ms <= MAX_MONITOR_TIMEOUT_MS:
            raise BackgroundTaskError(
                f"Monitor timeout must be between 1 and {MAX_MONITOR_TIMEOUT_MS} ms",
            )
        owner = self.owner_agent_id if owner_agent_id is None else owner_agent_id
        request_hash = hashlib.sha256(json.dumps(
            ["monitor_websocket", url, timeout_ms, description, owner],
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode("utf-8")).hexdigest()
        if idempotency_key:
            find_process = getattr(self.store, "get_process_task_by_idempotency", None)
            if callable(find_process):
                try:
                    existing = find_process(
                        self.session_id, self.project_root,
                        idempotency_key, request_hash,
                    )
                except ValueError as error:
                    raise BackgroundTaskError(str(error)) from error
                if existing is not None:
                    self._records[existing["task_id"]] = existing
                    return self._public_record(existing)
        if sum(
            record.get("status") in {
                "queued", "running", "awaiting_adoption",
                "cancel_requested", "cancelling",
                "cancel_failed",
            }
            for record in self._records.values()
        ) >= self.max_active:
            raise BackgroundTaskError(
                f"This session already has {self.max_active} active background tasks",
            )
        task_id = generate_task_id("monitor")
        output_limit = self._reserve_output(task_id)
        output_file = os.path.join(self._output_directory(), f"{task_id}.log")
        started = time.time()
        record: dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": task_id,
            "type": "monitor",
            "session_id": self.session_id,
            "project_root": self.project_root,
            "status": "queued",
            "description": (description or "WebSocket monitor").strip()[:300],
            "owner_agent_id": owner,
            "parent_agent_id": self.parent_agent_id,
            "parent_session_id": self.parent_session_id,
            "parent_session_chain": self.parent_session_chain,
            "owner_chain": self.owner_chain,
            "task_run_id": self.task_run_id,
            "creating_turn_id": self.creating_turn_id,
            "idempotency_key": idempotency_key,
            "policy_id": self.policy_id,
            "pid": None,
            "process_started_at": None,
            "started_at": started,
            "ended_at": None,
            "deadline": None,
            "exit_code": None,
            "error": None,
            "output_file": output_file,
            "output_limit": output_limit,
            "output_bytes": 0,
            "output_truncated": False,
            "event_sequence": 0,
            "output_event_sequence": 0,
            "background_visible": True,
            "notify_completion": True,
            "completion_event_id": f"{task_id}:completed",
            "completion_delivered": False,
            "completion_acknowledged": False,
            "completion_suppressed": False,
            "terminal_cause": None,
        }
        if idempotency_key:
            claim_process = getattr(self.store, "claim_process_task", None)
            if not callable(claim_process):
                self._pending_output_reservations.pop(task_id, None)
                raise BackgroundTaskError(
                    "Idempotent process starts require a persistent Store claim API",
                )
            try:
                claimed, existing = claim_process(
                    self.session_id,
                    self.project_root,
                    idempotency_key,
                    request_hash,
                    record,
                )
            except Exception:
                self._pending_output_reservations.pop(task_id, None)
                raise
            if not claimed:
                self._pending_output_reservations.pop(task_id, None)
                if existing is None:
                    raise BackgroundTaskError("Existing idempotent monitor record is unavailable")
                self._records[existing["task_id"]] = existing
                return self._public_record(existing)
            self._records[task_id] = record
        else:
            self._save(record)
        try:
            output_fd = os.open(output_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(output_fd)
        except OSError as error:
            record.update(
                status="failed",
                ended_at=time.time(),
                error=f"Could not create monitor output file: {type(error).__name__}.",
                terminal_cause="crash",
            )
            self._save(record)
            self._pending_output_reservations.pop(task_id, None)
            raise BackgroundTaskError("Could not create monitor output file") from error
        self._pending_output_reservations.pop(task_id, None)
        record.update(
            status="running",
            process_started_at=time.time(),
            deadline=time.time() + timeout_ms / 1000,
        )
        self._save(record)
        self._monitor_stops[task_id] = asyncio.Event()
        if on_output is not None:
            self._output_callbacks[task_id] = on_output
            self._output_event_stats[task_id] = [time.monotonic(), 0, 0]
        self._watchers[task_id] = asyncio.create_task(
            self._watch_websocket(
                task_id, url, resolved_host, port, hostname, timeout_ms / 1000,
            ),
            name=f"background-monitor-{task_id}",
        )
        return self._public_record(record)

    async def start_remote_mcp_task(
        self,
        *,
        server_name: str,
        remote_tool_name: str,
        descriptor_hash: str | None = None,
        description: str,
        timeout_ms: int,
        owner_agent_id: str | None,
        idempotency_key: str,
        request_hash: str,
        start_task: Callable[[], Any],
        poll_task: Callable[[str], Any],
        fetch_result: Callable[[str], Any],
        cancel_task: Callable[[str], Any],
        update_task: Callable[[str, dict[str, Any]], Any] | None = None,
        input_request_handler: Callable[[dict[str, Any]], Any] | None = None,
        result_to_text: Callable[[Any], str],
        wait_status: Callable[[str, float], Any] | None = None,
        release_task: Callable[[str], None] | None = None,
    ) -> dict[str, Any]:
        if self._closed:
            raise BackgroundTaskError("This task manager is shutting down")
        if not 1 <= timeout_ms <= MAX_TASK_TIMEOUT_MS:
            raise BackgroundTaskError(
                f"Remote MCP task timeout must be between 1 and {MAX_TASK_TIMEOUT_MS} ms",
            )
        owner = self.owner_agent_id if owner_agent_id is None else owner_agent_id
        find_process = getattr(self.store, "get_process_task_by_idempotency", None)
        if callable(find_process):
            try:
                existing = find_process(
                    self.session_id, self.project_root,
                    idempotency_key, request_hash,
                )
            except ValueError as error:
                raise BackgroundTaskError(str(error)) from error
            if existing is not None:
                self._records[existing["task_id"]] = existing
                return self._public_record(existing)
        active_count = sum(
            record.get("status") in {
                "queued", "running", "awaiting_adoption",
                "cancel_requested", "cancelling",
                "cancel_failed",
            }
            for record in self._records.values()
        )
        if active_count >= self.max_active:
            raise BackgroundTaskError(
                f"This session already has {self.max_active} active background tasks",
            )

        task_id = generate_task_id("mcp")
        output_limit = self._reserve_output(task_id)
        output_file = os.path.join(self._output_directory(), f"{task_id}.log")
        record: dict[str, Any] = {
            "schema_version": "1.0",
            "task_id": task_id,
            "type": "remote_mcp",
            "session_id": self.session_id,
            "project_root": self.project_root,
            "status": "queued",
            "description": description[:300],
            "owner_agent_id": owner,
            "parent_agent_id": self.parent_agent_id,
            "parent_session_id": self.parent_session_id,
            "parent_session_chain": self.parent_session_chain,
            "owner_chain": self.owner_chain,
            "task_run_id": self.task_run_id,
            "creating_turn_id": self.creating_turn_id,
            "policy_id": self.policy_id,
            "idempotency_key": idempotency_key,
            "server_name": server_name,
            "remote_tool_name": remote_tool_name,
            "descriptor_hash": descriptor_hash,
            "remote_task_id": None,
            "remote_status": None,
            "remote_ttl": None,
            "remote_expires_at": None,
            "remote_poll_interval_ms": None,
            "pid": None,
            "started_at": time.time(),
            "ended_at": None,
            "deadline": None,
            "exit_code": None,
            "error": None,
            "output_file": output_file,
            "output_limit": output_limit,
            "output_bytes": 0,
            "output_truncated": False,
            "event_sequence": 0,
            "output_event_sequence": 0,
            "completion_event_id": f"{task_id}:completion:1",
            "completion_sequence": 1,
            "completion_delivered": False,
            "completion_acknowledged": False,
            "completion_suppressed": False,
            "terminal_cause": None,
            "background_visible": True,
            "notify_completion": True,
        }
        claim_process = getattr(self.store, "claim_process_task", None)
        if not callable(claim_process):
            self._pending_output_reservations.pop(task_id, None)
            raise BackgroundTaskError("Remote MCP tasks require persistent process claims")
        try:
            claimed, existing = claim_process(
                self.session_id, self.project_root, idempotency_key,
                request_hash, record,
            )
        except Exception:
            self._pending_output_reservations.pop(task_id, None)
            raise
        if not claimed:
            self._pending_output_reservations.pop(task_id, None)
            if existing is None:
                raise BackgroundTaskError("Existing remote MCP task record is unavailable")
            self._records[existing["task_id"]] = existing
            return self._public_record(existing)
        self._records[task_id] = record
        try:
            output_fd = os.open(output_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(output_fd)
            remote_task = await start_task()
            remote_task_id = str(getattr(remote_task, "task_id", getattr(remote_task, "taskId", "")))
            if not remote_task_id:
                raise BackgroundTaskError("MCP server returned a task without an ID")
        except Exception as error:
            record.update(
                status="failed",
                ended_at=time.time(),
                error=f"Could not start remote MCP task: {type(error).__name__}.",
                terminal_cause="crash",
            )
            self._save(record)
            self._pending_output_reservations.pop(task_id, None)
            try:
                os.unlink(output_file)
            except OSError:
                pass
            raise BackgroundTaskError("Could not start remote MCP task") from error
        self._pending_output_reservations.pop(task_id, None)
        record.update(
            status="running",
            remote_task_id=remote_task_id,
            remote_status=str(getattr(remote_task, "status", "working")),
            remote_ttl=getattr(remote_task, "ttl_ms", getattr(remote_task, "ttl", None)),
            remote_expires_at=_remote_task_expiry(remote_task),
            remote_poll_interval_ms=getattr(remote_task, "poll_interval_ms", getattr(remote_task, "pollInterval", None)),
            deadline=time.time() + timeout_ms / 1000,
        )
        self._save(record)
        self._remote_task_callbacks[task_id] = {
            "poll": poll_task,
            "fetch": fetch_result,
            "cancel": cancel_task,
            "update": update_task,
            "input_request_handler": input_request_handler,
            "wait_status": wait_status,
            "result_to_text": result_to_text,
            "release": release_task,
        }
        self._watchers[task_id] = asyncio.create_task(
            self._watch_remote_mcp_task(task_id),
            name=f"background-mcp-task-{task_id}",
        )
        return self._public_record(record)

    async def _watch_websocket(
        self,
        task_id: str,
        url: str,
        resolved_host: str,
        port: int,
        hostname: str,
        timeout_seconds: float,
    ) -> None:
        record = self._records[task_id]
        stop_event = self._monitor_stops[task_id]
        status = "completed"
        error = None
        try:
            connection_options = {
                "open_timeout": min(10, timeout_seconds),
                "max_size": MAX_MONITOR_FRAME_BYTES,
                "proxy": None,
                "host": resolved_host,
                "port": port,
            }
            if url.startswith("wss://"):
                connection_options["server_hostname"] = hostname
            async with websockets.connect(
                url,
                **connection_options,
            ) as socket:
                while True:
                    remaining = record["deadline"] - time.time()
                    if remaining <= 0:
                        status, error = "timed_out", "Monitor exceeded its time limit."
                        break
                    receive = asyncio.create_task(socket.recv())
                    stopped = asyncio.create_task(stop_event.wait())
                    done, pending = await asyncio.wait(
                        (receive, stopped),
                        timeout=remaining,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    if not done:
                        status, error = "timed_out", "Monitor exceeded its time limit."
                        break
                    if stopped in done:
                        status = "cancelled"
                        break
                    message = receive.result()
                    if isinstance(message, bytes):
                        status, error = "failed", "Binary WebSocket events are not supported."
                        break
                    raw = str(message).encode("utf-8")
                    if len(raw) > MAX_MONITOR_FRAME_BYTES:
                        status, error = "failed", "WebSocket event exceeded the size limit."
                        break
                    if record["output_bytes"] + len(raw) + 1 > int(
                        record.get("output_limit", self.max_output_bytes),
                    ):
                        record["output_truncated"] = True
                        status, error = "failed", "Monitor exceeded the output limit."
                        break
                    with open(record["output_file"], "ab") as output:
                        output.write(raw + b"\n")
                    record["output_bytes"] += len(raw) + 1
                    self._emit_monitor_line(task_id, record, raw)
                    self._save(record)
        except websockets.exceptions.ConnectionClosedOK:
            status = "completed"
        except asyncio.CancelledError:
            status = "cancelled"
            raise
        except Exception as exception:
            status = "failed"
            error = type(exception).__name__
        finally:
            cancelled = status == "cancelled" or task_id in self._cancel_requested
            terminal_cause = (
                self._cancel_causes.get(task_id)
                or ("user_stop" if cancelled else None)
            )
            if not cancelled:
                if status == "timed_out":
                    terminal_cause = "timeout"
                elif error and any(token in error.lower() for token in ("limit", "size")):
                    terminal_cause = "limit"
                elif status == "failed":
                    terminal_cause = "crash"
                else:
                    terminal_cause = "natural_exit"
            self._set_completion_identity(record)
            record.update(
                status="cancelled" if cancelled else status,
                ended_at=time.time(),
                error=None if cancelled else error,
                completion_suppressed=cancelled or self._closed,
                terminal_cause=terminal_cause or "owner_ended",
            )
            self._save(record)
            self._monitor_stops.pop(task_id, None)
            self._watchers.pop(task_id, None)
            self._output_callbacks.pop(task_id, None)
            self._output_event_stats.pop(task_id, None)
            self._cancel_requested.discard(task_id)
            self._cancel_causes.pop(task_id, None)
            if not record["completion_suppressed"]:
                self._notify_completion(record)

    async def _watch_remote_mcp_task(self, task_id: str) -> None:
        record = self._records[task_id]
        callbacks = self._remote_task_callbacks[task_id]
        status = "failed"
        error = None
        terminal_cause = "crash"
        input_rounds = 0
        try:
            while True:
                if time.time() >= float(record["deadline"]):
                    status = "timed_out"
                    error = "Remote MCP task exceeded its local time limit."
                    terminal_cause = "timeout"
                    try:
                        await callbacks["cancel"](record["remote_task_id"])
                    except Exception:
                        pass
                    break
                remote_expires_at = record.get("remote_expires_at")
                if (
                    isinstance(remote_expires_at, (int, float))
                    and time.time() >= remote_expires_at
                ):
                    status = "orphaned"
                    error = "Remote MCP task retention expired before its result was recovered."
                    terminal_cause = "crash"
                    try:
                        await callbacks["cancel"](record["remote_task_id"])
                    except Exception:
                        pass
                    break
                remote = await self._remote_request_with_retries(
                    callbacks["poll"], record["remote_task_id"],
                )
                remote_status = str(getattr(remote, "status", "unknown"))
                record["remote_status"] = remote_status
                self._save(record)
                if remote_status == "input_required":
                    input_rounds += 1
                    input_handler = callbacks.get("input_request_handler")
                    update_task = callbacks.get("update")
                    requests = getattr(remote, "input_requests", None)
                    if (
                        input_rounds > 3
                        or not callable(input_handler)
                        or not callable(update_task)
                        or not isinstance(requests, dict)
                    ):
                        raise BackgroundTaskError(
                            "Remote MCP task requires input the host cannot safely resolve",
                        )
                    responses = await input_handler(requests)
                    if not isinstance(responses, dict) or set(responses) != set(requests):
                        raise BackgroundTaskError(
                            "Host did not provide a complete response to the MCP task input request",
                        )
                    await update_task(record["remote_task_id"], responses)
                    continue
                if remote_status in {"completed", "failed", "cancelled"}:
                    if remote_status == "completed":
                        result = getattr(remote, "result", None)
                        if result is None:
                            for _attempt in range(5):
                                remote = await self._remote_request_with_retries(
                                    callbacks["poll"], record["remote_task_id"],
                                )
                                result = getattr(remote, "result", None)
                                if result is not None:
                                    break
                                await asyncio.sleep(0.1)
                        if result is None:
                            result = await self._remote_request_with_retries(
                                callbacks["fetch"], record["remote_task_id"],
                            )
                        if result is None:
                            raise BackgroundTaskError(
                                "Completed MCP task did not include a result payload",
                            )
                        output = str(callbacks["result_to_text"](result))
                        encoded = output.encode("utf-8", errors="replace")
                        output_limit = int(record.get("output_limit", self.max_output_bytes))
                        if len(encoded) > output_limit:
                            encoded = encoded[:output_limit]
                            record["output_truncated"] = True
                        with open(record["output_file"], "wb") as target:
                            target.write(encoded)
                        record["output_bytes"] = len(encoded)
                        status = "failed" if bool(getattr(result, "isError", False)) else "completed"
                        terminal_cause = "crash" if status == "failed" else "natural_exit"
                        error = "MCP task returned an error result." if status == "failed" else None
                    elif remote_status == "cancelled":
                        status = "cancelled"
                        terminal_cause = self._cancel_causes.get(
                            task_id, "remote_cancelled",
                        )
                    else:
                        status = "failed"
                        terminal_cause = "crash"
                        error = "Remote MCP task failed."
                    break
                poll_ms = getattr(remote, "poll_interval_ms", getattr(remote, "pollInterval", None))
                interval = 1.0 if not isinstance(poll_ms, int) else poll_ms / 1000
                interval = max(0.25, min(interval, 30))
                wait_status = callbacks.get("wait_status")
                if callable(wait_status):
                    await wait_status(record["remote_task_id"], interval)
                else:
                    await asyncio.sleep(interval)
        except asyncio.CancelledError:
            if task_id in self._remote_cancel_failed:
                status = "cancel_failed"
                terminal_cause = self._cancel_causes.get(task_id, "owner_ended")
                error = "Remote MCP server did not confirm cancellation."
            else:
                status = "cancelled"
                terminal_cause = self._cancel_causes.get(task_id, "user_stop")
                error = None
        except Exception as exception:
            status = "orphaned"
            terminal_cause = "crash"
            error = f"Remote MCP task could not be recovered: {type(exception).__name__}."
            expires_at = record.get("remote_expires_at")
            record["remote_recoverable"] = not (
                isinstance(expires_at, (int, float)) and time.time() >= expires_at
            )
        finally:
            cancelled = task_id in self._cancel_requested
            if cancelled and status not in {"cancelled", "cancel_failed"}:
                status = "cancel_failed"
                terminal_cause = self._cancel_causes.get(task_id, "user_stop")
                error = "Remote MCP server did not confirm cancellation."
            self._set_completion_identity(record)
            record.update(
                status=status,
                ended_at=time.time(),
                error=error,
                terminal_cause=terminal_cause,
                completion_suppressed=(
                    cancelled or self._closed
                    or status in {"cancelled", "cancel_failed"}
                ),
            )
            self._save(record)
            self._watchers.pop(task_id, None)
            self._remote_task_callbacks.pop(task_id, None)
            release = callbacks.get("release")
            if callable(release):
                try:
                    release(str(record.get("remote_task_id", "")))
                except Exception:
                    pass
            self._cancel_requested.discard(task_id)
            self._cancel_causes.pop(task_id, None)
            self._remote_cancel_failed.discard(task_id)
            if not record["completion_suppressed"]:
                self._notify_completion(record)

    @staticmethod
    async def _remote_request_with_retries(
        request: Callable[[str], Any],
        remote_task_id: str,
    ) -> Any:
        for attempt in range(3):
            try:
                return await request(remote_task_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                if attempt == 2:
                    raise
                await asyncio.sleep(0.25 * (attempt + 1))

    def recover_remote_mcp_tasks(
        self,
        server_name: str,
        *,
        poll_task: Callable[[str], Any],
        fetch_result: Callable[[str], Any],
        cancel_task: Callable[[str], Any],
        result_to_text: Callable[[Any], str],
        wait_status: Callable[[str, float], Any] | None = None,
        release_task: Callable[[str], None] | None = None,
        input_request_handler: Callable[[dict[str, Any]], Any] | None = None,
    ) -> int:
        recovered = 0
        for task_id, record in self._records.items():
            if (
                record.get("type") != "remote_mcp"
                or record.get("server_name") != server_name
                or record.get("status") != "orphaned"
                or not record.get("remote_recoverable")
                or not record.get("remote_task_id")
            ):
                continue
            expires_at = record.get("remote_expires_at")
            if isinstance(expires_at, (int, float)) and time.time() >= expires_at:
                record.update(
                    remote_recoverable=False,
                    error="Remote MCP task retention expired before status recovery.",
                    ended_at=time.time(),
                )
                self._save(record)
                continue
            record.update(
                status="running",
                error=None,
                ended_at=None,
                remote_recoverable=False,
            )
            self._remote_task_callbacks[task_id] = {
                "poll": poll_task,
                "fetch": fetch_result,
                "cancel": cancel_task,
                "update": None,
                "input_request_handler": input_request_handler,
                "wait_status": wait_status,
                "result_to_text": result_to_text,
                "release": release_task,
            }
            self._save(record)
            self._watchers[task_id] = asyncio.create_task(
                self._watch_remote_mcp_task(task_id),
                name=f"background-remote-mcp-{task_id}",
            )
            recovered += 1
        return recovered

    async def _watch(
        self,
        task_id: str,
        process: asyncio.subprocess.Process,
        timeout_seconds: float,
    ) -> None:
        record = self._records[task_id]
        overflow = asyncio.Event()
        reader = asyncio.create_task(
            self._capture_output(task_id, record, process, overflow),
        )
        wait_task = asyncio.create_task(process.wait())
        overflow_task = asyncio.create_task(overflow.wait())
        timed_out = False
        try:
            done, _ = await asyncio.wait(
                (wait_task, overflow_task),
                timeout=timeout_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if wait_task not in done:
                timed_out = not overflow.is_set()
                await self._terminate(process)
            elif overflow.is_set():
                await self._terminate(process)
            await asyncio.wait_for(reader, timeout=2)
        except asyncio.CancelledError:
            await self._terminate(process)
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
            raise
        except asyncio.TimeoutError:
            await self._terminate(process)
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)
            record["output_truncated"] = True
        finally:
            for pending in (wait_task, overflow_task):
                if not pending.done():
                    pending.cancel()
            await asyncio.gather(wait_task, overflow_task, return_exceptions=True)
            self._processes.pop(task_id, None)
            self._watchers.pop(task_id, None)
            self._output_callbacks.pop(task_id, None)
            self._output_event_stats.pop(task_id, None)
            workspace = self._sandbox_workspaces.pop(task_id, None)
            if workspace is not None:
                workspace.cleanup()

        cancelled = task_id in self._cancel_requested
        if cancelled:
            status, error = "cancelled", None
        elif timed_out:
            status, error = "timed_out", "Background command exceeded its time limit."
        elif overflow.is_set():
            status, error = "failed", "Background command exceeded the output limit."
        elif process.returncode == 0:
            status, error = "completed", None
        else:
            status, error = "failed", f"Process exited with code {process.returncode}."
        terminal_cause = self._cancel_causes.get(task_id)
        if terminal_cause is None:
            if cancelled:
                terminal_cause = "user_stop"
            elif timed_out:
                terminal_cause = "timeout"
            elif overflow.is_set():
                terminal_cause = "limit"
            else:
                terminal_cause = "natural_exit"
        self._set_completion_identity(record)

        record.update(
            status=status,
            ended_at=time.time(),
            exit_code=process.returncode,
            error=error,
            completion_suppressed=cancelled or self._closed,
            terminal_cause=terminal_cause,
        )
        self._save(record)
        self._cancel_requested.discard(task_id)
        self._cancel_causes.pop(task_id, None)
        if not record["completion_suppressed"]:
            event = {
                "event_id": record["completion_event_id"],
                "type": "process_completed",
                "session_id": self.session_id,
                "task_id": task_id,
                "owner_agent_id": record.get("owner_agent_id"),
                "parent_agent_id": record.get("parent_agent_id"),
                "parent_session_id": record.get("parent_session_id"),
                "parent_session_chain": record.get("parent_session_chain", []),
                "owner_chain": record.get("owner_chain", []),
                "task_run_id": record.get("task_run_id"),
                "creating_turn_id": record.get("creating_turn_id"),
                "policy_id": record.get("policy_id"),
                "status": status,
                "exit_code": process.returncode,
                "output_file": record["output_file"],
                "output_bytes": record["output_bytes"],
                "output_truncated": record["output_truncated"],
                "untrusted": True,
            }
            self._notify_completion(record, event)

    def _notify_completion(
        self,
        record: dict[str, Any],
        event: dict[str, Any] | None = None,
    ) -> None:
        if (
            self.on_complete is None
            or record.get("completion_suppressed")
            or not record.get("notify_completion", True)
        ):
            return
        if event is None:
            event = {
                "event_id": record.get("completion_event_id"),
                "type": "process_completed",
                "session_id": self.session_id,
                "task_id": record.get("task_id"),
                "owner_agent_id": record.get("owner_agent_id"),
                "parent_agent_id": record.get("parent_agent_id"),
                "parent_session_id": record.get("parent_session_id"),
                "parent_session_chain": record.get("parent_session_chain", []),
                "owner_chain": record.get("owner_chain", []),
                "task_run_id": record.get("task_run_id"),
                "creating_turn_id": record.get("creating_turn_id"),
                "policy_id": record.get("policy_id"),
                "status": record.get("status"),
                "exit_code": record.get("exit_code"),
                "output_file": record.get("output_file"),
                "output_bytes": record.get("output_bytes", 0),
                "output_truncated": record.get("output_truncated", False),
                "sequence": record.get("completion_sequence"),
                "untrusted": True,
            }
        try:
            self.on_complete(event)
            record["completion_delivered"] = True
            self._save(record)
        except Exception:
            pass

    def acknowledge_completion(self, task_id: str) -> None:
        record = self._records.get(task_id)
        if record is None or record.get("completion_suppressed"):
            return
        record["completion_acknowledged"] = True
        self._save(record)

    def promote(self, task_id: str) -> dict[str, Any]:
        record = self._records.get(task_id)
        if record is None:
            raise BackgroundTaskError("Unknown task ID")
        record["background_visible"] = True
        record["notify_completion"] = True
        self._save(record)
        if (
            record.get("status") not in {
                "queued", "running", "awaiting_adoption",
                "cancel_requested", "cancelling",
                "cancel_failed",
            }
            and not record.get("completion_acknowledged")
        ):
            self._notify_completion(record)
        return self._public_record(record)

    def await_parent_adoption(self, task_id: str) -> dict[str, Any]:
        record = self._records.get(task_id)
        if record is None or not record.get("adoption_allowed"):
            raise BackgroundTaskError("Parent adoption was not authorized for this handle")
        if record.get("status") not in {
            "queued", "running", "awaiting_adoption",
            "cancel_requested", "cancelling",
        }:
            return self._public_record(record)
        deadline = time.time() + CHILD_HANDLE_ADOPTION_GRACE_SECONDS
        record.update(
            status="awaiting_adoption",
            awaiting_adoption=True,
            adoption_deadline=deadline,
        )
        self._save(record)
        previous = self._adoption_watchers.pop(task_id, None)
        if previous is not None:
            previous.cancel()
        self._adoption_watchers[task_id] = asyncio.create_task(
            self._expire_unadopted_handle(task_id, deadline),
            name=f"background-adoption-deadline-{task_id}",
        )
        return self._public_record(record)

    async def _expire_unadopted_handle(self, task_id: str, deadline: float) -> None:
        try:
            await asyncio.sleep(max(0, deadline - time.time()))
            record = self._records.get(task_id)
            if (
                record is not None
                and record.get("awaiting_adoption")
                and not record.get("adopted")
            ):
                await self.stop(
                    task_id,
                    owner_agent_id=record.get("owner_agent_id"),
                    terminal_cause="owner_ended",
                )
        except asyncio.CancelledError:
            raise
        finally:
            self._adoption_watchers.pop(task_id, None)

    def adopt_task(
        self,
        task_id: str,
        *,
        parent_agent_id: str | None,
        parent_session_id: str,
    ) -> dict[str, Any]:
        record = self._records.get(task_id)
        if record is None:
            raise BackgroundTaskError("Unknown task ID")
        if (
            not record.get("awaiting_adoption")
            or not record.get("adoption_allowed")
            or record.get("parent_agent_id") != parent_agent_id
            or record.get("parent_session_id") != parent_session_id
        ):
            raise BackgroundTaskError(
                "Only the direct parent may adopt a handle explicitly authorized for adoption",
            )
        if record.get("status") not in {
            "queued", "running", "awaiting_adoption",
            "cancel_requested", "cancelling",
        }:
            raise BackgroundTaskError("Only an active handle can be adopted")
        record.update(
            status="running",
            awaiting_adoption=False,
            adopted=True,
            adopted_by_agent_id=parent_agent_id,
            adopted_at=time.time(),
            adoption_deadline=None,
            background_visible=True,
            notify_completion=True,
        )
        self._save(record)
        watcher = self._adoption_watchers.pop(task_id, None)
        if watcher is not None:
            watcher.cancel()
        return self._public_record(record)

    def forget(
        self,
        task_id: str,
        *,
        owner_agent_id: str | None = None,
        delete_output: bool = False,
    ) -> None:
        record = self._records.get(task_id)
        if record is None:
            return
        owner = self.owner_agent_id if owner_agent_id is None else owner_agent_id
        if record.get("owner_agent_id") != owner:
            raise BackgroundTaskError("This task is owned by a different agent")
        if record.get("status") in {
            "queued", "running", "awaiting_adoption",
            "cancel_requested", "cancelling",
            "cancel_failed",
        }:
            raise BackgroundTaskError("Cannot forget a running background task")
        self.store.delete_process_task(
            self.session_id, self.project_root, task_id,
        )
        self._records.pop(task_id, None)
        if delete_output:
            try:
                os.unlink(record.get("output_file", ""))
            except OSError:
                pass
    async def _capture_output(
        self,
        task_id: str,
        record: dict[str, Any],
        process: asyncio.subprocess.Process,
        overflow: asyncio.Event,
    ) -> None:
        if process.stdout is None:
            return
        remaining = int(record.get("output_limit", self.max_output_bytes))
        output_path = Path(record["output_file"])
        line_buffer = bytearray()
        with output_path.open("ab") as output:
            while True:
                chunk = await process.stdout.read(8192)
                if not chunk:
                    break
                kept = chunk[:remaining]
                if kept:
                    output.write(kept)
                    output.flush()
                    record["output_bytes"] += len(kept)
                    remaining -= len(kept)
                if len(kept) < len(chunk):
                    record["output_truncated"] = True
                    overflow.set()
                    break
                if record.get("type") == "monitor" or task_id in self._output_callbacks:
                    line_buffer.extend(chunk)
                    while b"\n" in line_buffer:
                        line, _, rest = line_buffer.partition(b"\n")
                        self._emit_monitor_line(task_id, record, line)
                        line_buffer = bytearray(rest)
                    while len(line_buffer) > MAX_MONITOR_EVENT_BYTES:
                        self._emit_monitor_line(
                            task_id,
                            record,
                            bytes(line_buffer[:MAX_MONITOR_EVENT_BYTES]),
                            truncated=True,
                        )
                        del line_buffer[:MAX_MONITOR_EVENT_BYTES]
            if line_buffer and (
                record.get("type") == "monitor"
                or task_id in self._output_callbacks
            ):
                self._emit_monitor_line(task_id, record, bytes(line_buffer))
        self._save(record)

    def _emit_monitor_line(
        self,
        task_id: str,
        record: dict[str, Any],
        raw_line: bytes,
        *,
        truncated: bool = False,
    ) -> None:
        callback = self._output_callbacks.get(task_id)
        if callback is None:
            return
        if len(raw_line) > MAX_MONITOR_EVENT_BYTES:
            raw_line = raw_line[:MAX_MONITOR_EVENT_BYTES]
            truncated = True
        now = time.monotonic()
        stats = self._output_event_stats[task_id]
        if now - float(stats[0]) >= 1:
            stats[0], stats[1] = now, 0
        if int(stats[1]) >= MAX_MONITOR_EVENTS_PER_SECOND:
            stats[2] = int(stats[2]) + 1
            return
        stats[1] = int(stats[1]) + 1
        sequence = max(
            int(record.get("event_sequence", 0)),
            int(record.get("output_event_sequence", 0)),
        ) + 1
        record["event_sequence"] = sequence
        record["output_event_sequence"] = sequence
        event = {
            "event_id": f"{task_id}:output:{sequence}",
            "type": "monitor_output",
            "session_id": self.session_id,
            "task_id": task_id,
            "sequence": sequence,
            "owner_agent_id": record.get("owner_agent_id"),
            "parent_agent_id": record.get("parent_agent_id"),
            "parent_session_id": record.get("parent_session_id"),
            "parent_session_chain": record.get("parent_session_chain", []),
            "owner_chain": record.get("owner_chain", []),
            "task_run_id": record.get("task_run_id"),
            "creating_turn_id": record.get("creating_turn_id"),
            "policy_id": record.get("policy_id"),
            "message": raw_line.decode("utf-8", errors="replace"),
            "truncated": truncated,
            "dropped_before": int(stats[2]),
            "untrusted": True,
        }
        stats[2] = 0
        event_row_id = self.store.append_process_event(
            self.session_id, self.project_root, task_id, event,
        )
        if len(self._monitor_event_page) >= MAX_MONITOR_EVENT_DELIVERY_BATCH:
            return
        self._monitor_event_page.add(event["event_id"])
        try:
            callback(event)
        except Exception:
            self._monitor_event_page.discard(event["event_id"])
            self._replay_monitor_events()
            return
        self._monitor_event_cursor = max(self._monitor_event_cursor, event_row_id)

    async def _terminate(self, process: asyncio.subprocess.Process) -> None:
        if process.returncode is not None:
            return
        if os.name == "nt":
            try:
                killer = await asyncio.create_subprocess_exec(
                    "taskkill", "/PID", str(process.pid), "/T", "/F",
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                await asyncio.wait_for(killer.wait(), timeout=3)
            except (OSError, asyncio.TimeoutError):
                if process.returncode is None:
                    process.kill()
            if process.returncode is None:
                await process.wait()
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            await asyncio.wait_for(process.wait(), timeout=1)
            return
        except asyncio.TimeoutError:
            pass
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await process.wait()

    async def wait(self, task_id: str) -> dict[str, Any]:
        watcher = self._watchers.get(task_id)
        if watcher is not None:
            await asyncio.shield(watcher)
        record = self._records.get(task_id)
        if record is None:
            raise BackgroundTaskError("Unknown task ID")
        return self._public_record(record)

    def list_tasks(
        self,
        *,
        owner_agent_id: str | None = None,
        include_children: bool = False,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        owner = self.owner_agent_id if owner_agent_id is None else owner_agent_id
        records = list(self._records.values())
        if not include_children:
            records = [record for record in records if record.get("owner_agent_id") == owner]
        else:
            list_descendants = getattr(self.store, "list_descendant_process_tasks", None)
            if callable(list_descendants):
                for record in list_descendants(
                    self.session_id, self.project_root, limit=max(1, min(limit, 100)),
                ):
                    self._records.setdefault(record["task_id"], record)
                    records.append(record)
        records = [
            record for record in records
            if record.get("background_visible", True)
            or record.get("status") == "orphaned"
        ]
        records.sort(key=lambda item: item.get("started_at", 0), reverse=True)
        return [self._public_record(record) for record in records[:max(1, min(limit, 100))]]
    async def stop(
        self,
        task_id: str,
        *,
        owner_agent_id: str | None = None,
        terminal_cause: str = "user_stop",
    ) -> dict[str, Any]:
        record = self._records.get(task_id)
        if record is None:
            raise BackgroundTaskError("Unknown task ID")
        owner = self.owner_agent_id if owner_agent_id is None else owner_agent_id
        if record.get("owner_agent_id") != owner:
            raise BackgroundTaskError("This task is owned by a different agent")
        if record.get("status") not in {
            "queued", "running", "awaiting_adoption",
            "cancel_requested", "cancelling",
            "cancel_failed",
        }:
            return self._public_record(record)
        lock = self._cancel_locks.setdefault(task_id, asyncio.Lock())
        async with lock:
            if record.get("status") not in {
                "queued", "running", "awaiting_adoption",
                "cancel_requested", "cancelling",
                "cancel_failed",
            }:
                return self._public_record(record)
            watcher = self._watchers.get(task_id)
            process = self._processes.get(task_id)
            self._cancel_requested.add(task_id)
            self._cancel_causes[task_id] = terminal_cause
            record.update(status="cancel_requested", terminal_cause=terminal_cause)
            self._save(record)
            record["status"] = "cancelling"
            self._save(record)
            try:
                monitor_stop = self._monitor_stops.get(task_id)
                remote = self._remote_task_callbacks.get(task_id)
                if remote is not None:
                    await remote["cancel"](record["remote_task_id"])
                    record.update(status="cancel_requested", error=None)
                    self._save(record)
                    if watcher is not None:
                        try:
                            await asyncio.wait_for(asyncio.shield(watcher), timeout=1.0)
                        except asyncio.TimeoutError:
                            pass
                    return self._public_record(record)
                elif monitor_stop is not None:
                    monitor_stop.set()
                elif process is not None:
                    await self._terminate(process)
                if watcher is not None:
                    await asyncio.shield(watcher)
            except Exception as error:
                record.update(
                    status="cancel_failed",
                    error=f"Cancellation failed: {type(error).__name__}.",
                    terminal_cause="user_stop",
                )
                self._save(record)
                self._cancel_requested.discard(task_id)
                self._cancel_causes.pop(task_id, None)
                return self._public_record(record)
            if record.get("type") == "monitor":
                deleted_event_ids = self.store.delete_process_events_for_task(
                    self.session_id, self.project_root, task_id,
                )
                suppress_wakes = getattr(
                    self.store, "suppress_process_wakes_for_task", None,
                )
                if callable(suppress_wakes):
                    suppress_wakes(
                        self.session_id, self.project_root, task_id,
                    )
                self._monitor_event_page.difference_update(deleted_event_ids)
                if not self._monitor_event_page:
                    self._replay_monitor_events()
            return self._public_record(record)

    async def close(self, preserve_task_ids: frozenset[str] = frozenset()) -> None:
        if self._closed:
            return
        self._closed = not preserve_task_ids
        for task_id, callbacks in list(self._remote_task_callbacks.items()):
            if task_id in preserve_task_ids:
                continue
            record = self._records.get(task_id)
            if record is None:
                continue
            self._cancel_requested.add(task_id)
            self._cancel_causes[task_id] = "owner_ended"
            record.update(status="cancelling", terminal_cause="owner_ended")
            self._save(record)
            confirmed = False
            try:
                result = await callbacks["cancel"](str(record.get("remote_task_id", "")))
                confirmed = str(getattr(result, "status", "unknown")) == "cancelled"
            except Exception:
                pass
            if not confirmed:
                self._remote_cancel_failed.add(task_id)
                record.update(
                    status="cancel_failed",
                    error="Remote MCP server did not confirm owner-shutdown cancellation.",
                    completion_suppressed=True,
                )
                self._save(record)
            watcher = self._watchers.get(task_id)
            if watcher is not None and not watcher.done():
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)
        for task_id, stop_event in self._monitor_stops.items():
            if task_id in preserve_task_ids:
                continue
            self._cancel_requested.add(task_id)
            self._cancel_causes[task_id] = "owner_ended"
            record = self._records.get(task_id)
            if record is not None:
                record.update(status="cancelling", terminal_cause="owner_ended")
                self._save(record)
            stop_event.set()
        for task_id, process in list(self._processes.items()):
            if task_id in preserve_task_ids:
                continue
            self._cancel_requested.add(task_id)
            self._cancel_causes[task_id] = "owner_ended"
            record = self._records.get(task_id)
            if record is not None:
                record.update(status="cancelling", terminal_cause="owner_ended")
                self._save(record)
            await self._terminate(process)
        pending_watchers = [
            watcher for task_id, watcher in self._watchers.items()
            if task_id not in preserve_task_ids
        ]
        if pending_watchers:
            await asyncio.gather(*pending_watchers, return_exceptions=True)
        cancelled_adoption_watchers = []
        for task_id, watcher in list(self._adoption_watchers.items()):
            if task_id in preserve_task_ids:
                continue
            watcher.cancel()
            self._adoption_watchers.pop(task_id, None)
            cancelled_adoption_watchers.append(watcher)
        if cancelled_adoption_watchers:
            await asyncio.gather(*cancelled_adoption_watchers, return_exceptions=True)


def route_process_event_to_context(
    context: Any,
    event: dict[str, Any],
) -> dict[str, Any] | None:
    recipient_session = getattr(context, "session_id", None)
    recipient_agent = getattr(context, "agent_id", None)
    origin_session = str(event.get("session_id") or "")
    origin_agent = event.get("owner_agent_id")
    if not recipient_session or not origin_session:
        return None
    ancestry = event.get("parent_session_chain") or []
    is_owner = (
        origin_session == recipient_session
        and origin_agent == recipient_agent
    )
    is_ancestor = (
        origin_session != recipient_session
        and recipient_session in ancestry
    )
    if not is_owner and not is_ancestor:
        return None
    return {
        **event,
        "origin_session_id": origin_session,
        "origin_agent_id": origin_agent,
        "session_id": recipient_session,
        "owner_agent_id": recipient_agent,
    }


def get_background_task_manager(context: Any) -> BackgroundTaskManager:
    store = getattr(context, "_store", None)
    session_id = getattr(context, "session_id", None)
    project_root = getattr(context, "project_root", None)
    if store is None or not session_id or not project_root:
        raise BackgroundTaskError(
            "Background tasks require a persistent session Store and project root",
        )
    canonical_root = os.path.realpath(os.path.abspath(project_root))
    owner_agent_id = getattr(context, "agent_id", None)
    is_task_worker = getattr(context, "agent_type", None) == "task_worker"
    owner_chain = list(getattr(context, "owner_chain", []))
    if is_task_worker and len(owner_chain) > MAX_TASK_AGENT_DEPTH:
        raise BackgroundTaskError(
            f"Task worker nesting is limited to depth {MAX_TASK_AGENT_DEPTH}",
        )
    key = (session_id, canonical_root, owner_agent_id)
    managers = getattr(context, "_background_task_managers", None)
    if managers is None:
        managers = {}
        context._background_task_managers = managers
    manager = managers.get(key)
    if manager is None:
        manager = BackgroundTaskManager(
            store,
            session_id,
            canonical_root,
            owner_agent_id=owner_agent_id,
            parent_agent_id=getattr(context, "parent_agent_id", None),
            parent_session_id=getattr(context, "parent_session_id", None),
            parent_session_chain=getattr(context, "parent_session_chain", []),
            owner_chain=owner_chain,
            task_run_id=getattr(context, "task_run_id", None),
            creating_turn_id=(
                (getattr(context, "query_tracking", None) or {}).get("chainId")
            ),
            policy_id=getattr(context, "policy_id", None),
            on_complete=getattr(context, "on_background_task_complete", None),
            on_monitor_event=getattr(context, "on_background_monitor_event", None),
            max_active=(MAX_CHILD_BACKGROUND_TASKS if is_task_worker else MAX_ACTIVE_TASKS),
            max_output_bytes=(
                MAX_CHILD_BACKGROUND_OUTPUT_BYTES
                if is_task_worker else MAX_TASK_OUTPUT_BYTES
            ),
            max_session_output_bytes=(
                MAX_CHILD_BACKGROUND_OUTPUT_BYTES * 2
                if is_task_worker else MAX_SESSION_TASK_OUTPUT_BYTES
            ),
            max_task_timeout_ms=(
                MAX_CHILD_BACKGROUND_TIMEOUT_MS
                if is_task_worker else MAX_TASK_TIMEOUT_MS
            ),
            require_sandboxed_start=is_task_worker,
        )
        managers[key] = manager
    context._background_task_manager = manager
    return manager


async def close_owned_task_managers(context: Any) -> set[str]:
    session_id = getattr(context, "session_id", None)
    owner_agent_id = getattr(context, "agent_id", None)
    project_root = os.path.realpath(os.path.abspath(context.project_root))
    managers = getattr(context, "_background_task_managers", {})
    owned = [
        manager for manager in managers.values()
        if (
            manager.project_root == project_root
            and (
                (
                    manager.session_id == session_id
                    and manager.owner_agent_id == owner_agent_id
                )
                or (
                    owner_agent_id is not None
                    and owner_agent_id in manager.owner_chain
                )
            )
        )
    ]
    owned.sort(key=lambda manager: len(manager.owner_chain), reverse=True)
    preserved_handles: set[str] = set()
    for manager in owned:
        preserve: set[str] = set()
        for task_id, record in manager._records.items():
            if (
                record.get("adopted")
                and record.get("status") in {
                    "queued", "running", "awaiting_adoption",
                    "cancel_requested", "cancelling",
                }
            ):
                preserve.add(task_id)
                preserved_handles.add(task_id)
                continue
            if (
                record.get("adoption_allowed")
                and record.get("status") in {
                    "queued", "running", "awaiting_adoption",
                    "cancel_requested", "cancelling",
                }
            ):
                manager.await_parent_adoption(task_id)
                preserve.add(task_id)
                preserved_handles.add(task_id)
        await manager.close(frozenset(preserve))
    return preserved_handles


async def stop_owned_or_descendant_task(
    context: Any,
    task_id: str,
) -> dict[str, Any]:
    manager = get_background_task_manager(context)
    owner_agent_id = getattr(context, "agent_id", None)
    try:
        return await manager.stop(task_id, owner_agent_id=owner_agent_id)
    except BackgroundTaskError as error:
        if "different agent" not in str(error):
            raise

    store = getattr(context, "_store", None)
    session_id = getattr(context, "session_id", None)
    project_root = os.path.realpath(os.path.abspath(context.project_root))
    if store is None or not session_id:
        raise BackgroundTaskError("Descendant process control requires a persistent session")
    descendants = store.list_descendant_process_tasks(
        session_id, project_root, limit=500,
    )
    record = next(
        (item for item in descendants if item.get("task_id") == task_id),
        None,
    )
    if record is None:
        raise BackgroundTaskError("Task is not owned by this agent or a descendant")
    managers = getattr(context, "_background_task_managers", {})
    child_key = (
        record.get("session_id"),
        project_root,
        record.get("owner_agent_id"),
    )
    child_manager = managers.get(child_key)
    if child_manager is None:
        raise BackgroundTaskError(
            "Descendant process manager is unavailable; process status is not assumed live",
        )
    return await child_manager.stop(
        task_id, owner_agent_id=record.get("owner_agent_id"),
    )


def forget_owned_or_adopted_task(
    context: Any,
    task_id: str,
    *,
    delete_output: bool = False,
) -> None:
    manager = get_background_task_manager(context)
    owner_agent_id = getattr(context, "agent_id", None)
    try:
        manager.forget(
            task_id,
            owner_agent_id=owner_agent_id,
            delete_output=delete_output,
        )
        return
    except BackgroundTaskError as error:
        if "different agent" not in str(error):
            raise

    store = getattr(context, "_store", None)
    session_id = getattr(context, "session_id", None)
    project_root = os.path.realpath(os.path.abspath(context.project_root))
    if store is None or not session_id:
        raise BackgroundTaskError("Adopted task cleanup requires a persistent session")
    descendants = store.list_descendant_process_tasks(
        session_id, project_root, limit=500,
    )
    record = next(
        (item for item in descendants if item.get("task_id") == task_id),
        None,
    )
    if (
        record is None
        or not record.get("adopted")
        or record.get("adopted_by_agent_id") != owner_agent_id
        or record.get("parent_session_id") != session_id
    ):
        raise BackgroundTaskError("Only an adopted direct-child handle can be forgotten")
    child_key = (
        record.get("session_id"),
        project_root,
        record.get("owner_agent_id"),
    )
    child_manager = getattr(context, "_background_task_managers", {}).get(child_key)
    if child_manager is None:
        raise BackgroundTaskError("The adopted task manager is unavailable")
    child_manager.forget(
        task_id,
        owner_agent_id=record.get("owner_agent_id"),
        delete_output=delete_output,
    )


def adopt_direct_descendant_task(context: Any, task_id: str) -> dict[str, Any]:
    store = getattr(context, "_store", None)
    session_id = getattr(context, "session_id", None)
    owner_agent_id = getattr(context, "agent_id", None)
    project_root = os.path.realpath(os.path.abspath(context.project_root))
    if store is None or not session_id:
        raise BackgroundTaskError("Task adoption requires a persistent session")
    descendants = store.list_descendant_process_tasks(
        session_id, project_root, limit=500,
    )
    record = next(
        (item for item in descendants if item.get("task_id") == task_id),
        None,
    )
    if (
        record is None
        or record.get("parent_agent_id") != owner_agent_id
        or record.get("parent_session_id") != session_id
    ):
        raise BackgroundTaskError("Only a direct descendant handle can be adopted")
    managers = getattr(context, "_background_task_managers", {})
    child_key = (
        record.get("session_id"),
        project_root,
        record.get("owner_agent_id"),
    )
    child_manager = managers.get(child_key)
    if child_manager is None:
        raise BackgroundTaskError("The descendant handle is no longer available to adopt")
    return child_manager.adopt_task(
        task_id,
        parent_agent_id=owner_agent_id,
        parent_session_id=session_id,
    )


__all__ = [
    "BackgroundTaskError", "BackgroundTaskManager", "DEFAULT_TASK_TIMEOUT_MS",
    "MAX_ACTIVE_TASKS", "MAX_TASK_OUTPUT_BYTES", "MAX_TASK_TIMEOUT_MS",
    "adopt_direct_descendant_task", "close_owned_task_managers",
    "forget_owned_or_adopted_task", "get_background_task_manager",
    "stop_owned_or_descendant_task",
]
