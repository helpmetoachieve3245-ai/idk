"""Offline lifecycle tests for session-owned background processes."""
import asyncio
import os
import tempfile
import time

import background_tasks
from background_tasks import (
    BackgroundTaskManager,
    close_owned_task_managers,
    route_process_event_to_context,
)


class MemoryStore:
    def __init__(self, path):
        self.path = path
        self.records = {}
        self.events = {}
        self.next_event_id = 1

    def list_process_tasks(self, session_id, project_root, limit=100):
        return [
            dict(record) for (stored_session, _task_id), record in self.records.items()
            if stored_session == session_id and record.get("project_root") == project_root
        ]

    def save_process_task(self, session_id, project_root, record):
        record = {**record, "project_root": project_root}
        self.records[(session_id, record["task_id"])] = dict(record)

    def claim_process_task(
        self, session_id, project_root, idempotency_key, request_hash, task,
    ):
        key = (session_id, project_root, idempotency_key)
        existing = getattr(self, "idempotency", {}).get(key)
        if existing is not None:
            old_hash, task_id = existing
            if old_hash != request_hash:
                raise ValueError("Process idempotency key was reused with different arguments")
            return False, self.get_process_task(session_id, project_root, task_id)
        self.idempotency = getattr(self, "idempotency", {})
        self.idempotency[key] = (request_hash, task["task_id"])
        self.save_process_task(session_id, project_root, task)
        return True, dict(task)

    def get_process_task_by_idempotency(
        self, session_id, project_root, idempotency_key, request_hash,
    ):
        existing = getattr(self, "idempotency", {}).get(
            (session_id, project_root, idempotency_key),
        )
        if existing is None:
            return None
        old_hash, task_id = existing
        if old_hash != request_hash:
            raise ValueError("Process idempotency key was reused with different arguments")
        return self.get_process_task(session_id, project_root, task_id)

    def get_process_task(self, session_id, project_root, task_id):
        record = self.records.get((session_id, task_id))
        if record is None or record.get("project_root") != project_root:
            return None
        return dict(record)

    def delete_process_task(self, session_id, project_root, task_id):
        record = self.records.get((session_id, task_id))
        if record is not None and record.get("project_root") == project_root:
            self.records.pop((session_id, task_id), None)
        self.delete_process_events_for_task(session_id, project_root, task_id)

    def append_process_event(self, session_id, project_root, task_id, event):
        key = (session_id, project_root, task_id, event["event_id"])
        if key not in self.events:
            self.events[key] = (self.next_event_id, dict(event))
            self.next_event_id += 1
        return self.events[key][0]

    def list_pending_process_events(self, session_id, project_root, *, after_id=0, limit=20):
        rows = [
            {"id": row_id, "event": dict(event)}
            for (stored_session, stored_root, _task_id, _event_id), (row_id, event)
            in self.events.items()
            if stored_session == session_id and stored_root == project_root and row_id > after_id
        ]
        return sorted(rows, key=lambda row: row["id"])[:limit]

    def acknowledge_process_event(self, session_id, project_root, event_id):
        self.events = {
            key: event for key, event in self.events.items()
            if key[:2] != (session_id, project_root) or key[3] != event_id
        }

    def delete_process_events_for_task(self, session_id, project_root, task_id):
        deleted = [
            key[3] for key in self.events
            if key[:3] == (session_id, project_root, task_id)
        ]
        self.events = {
            key: event for key, event in self.events.items()
            if key[:3] != (session_id, project_root, task_id)
        }
        return deleted


async def main():
    parent_context = type("Context", (), {
        "session_id": "parent-session",
        "agent_id": None,
    })()
    child_event = {
        "event_id": "child:output:1",
        "session_id": "child-session",
        "owner_agent_id": "child-agent",
        "parent_session_chain": ["parent-session"],
    }
    routed_event = route_process_event_to_context(parent_context, child_event)
    assert routed_event["session_id"] == "parent-session"
    assert routed_event["owner_agent_id"] is None
    assert routed_event["origin_session_id"] == "child-session"
    assert routed_event["origin_agent_id"] == "child-agent"
    unrelated_context = type("Context", (), {
        "session_id": "unrelated-session",
        "agent_id": None,
    })()
    assert route_process_event_to_context(unrelated_context, child_event) is None
    print("✅ Process events route only to a recorded active ancestor")

    if os.name != "posix":
        print("⏭️ Background process tests currently require POSIX process groups")
        return

    with tempfile.TemporaryDirectory() as root:
        store = MemoryStore(os.path.join(root, "agent.db"))
        events = []
        manager = BackgroundTaskManager(
            store, "session-a", root, on_complete=events.append,
        )

        parent_handle = await manager.start("sleep 10", timeout_ms=5_000)
        child_manager = BackgroundTaskManager(
            store,
            "child-session",
            root,
            owner_agent_id="child-agent",
            parent_session_id="session-a",
            parent_session_chain=["session-a"],
            owner_chain=["child-agent"],
        )
        child_handle = await child_manager.start("sleep 10", timeout_ms=5_000)
        grandchild_manager = BackgroundTaskManager(
            store,
            "grandchild-session",
            root,
            owner_agent_id="grandchild-agent",
            parent_agent_id="child-agent",
            parent_session_id="child-session",
            parent_session_chain=["session-a", "child-session"],
            owner_chain=["child-agent", "grandchild-agent"],
        )
        grandchild_handle = await grandchild_manager.start(
            "sleep 10", timeout_ms=5_000,
        )
        shared_managers = {
            ("session-a", os.path.realpath(root), None): manager,
            ("child-session", os.path.realpath(root), "child-agent"): child_manager,
            ("grandchild-session", os.path.realpath(root), "grandchild-agent"): grandchild_manager,
        }
        await close_owned_task_managers(type("Context", (), {
            "session_id": "child-session",
            "agent_id": "child-agent",
            "project_root": root,
            "_background_task_managers": shared_managers,
        })())
        child_after_owner_exit = child_manager._records[child_handle["task_id"]]
        grandchild_after_owner_exit = grandchild_manager._records[
            grandchild_handle["task_id"]
        ]
        assert child_after_owner_exit["status"] == "cancelled"
        assert child_after_owner_exit["terminal_cause"] == "owner_ended"
        assert grandchild_after_owner_exit["status"] == "cancelled"
        assert grandchild_after_owner_exit["terminal_cause"] == "owner_ended"
        assert manager._records[parent_handle["task_id"]]["status"] == "running"
        await manager.stop(parent_handle["task_id"])
        await child_manager.close()
        await grandchild_manager.close()
        print("✅ Child owner teardown cancels descendant handles but not ancestors")

        task = await manager.start(
            "printf 'hello background\\n'",
            timeout_ms=2_000,
            description="background output test",
        )
        assert task["status"] == "running"
        completed = await manager.wait(task["task_id"])
        assert completed["status"] == "completed", completed
        assert completed["exit_code"] == 0
        with open(completed["output_file"], encoding="utf-8") as output:
            assert output.read() == "hello background\n"
        assert len(events) == 1
        assert events[0]["untrusted"] is True
        assert events[0]["event_id"] == f"{task['task_id']}:completion:1"
        assert manager._records[task["task_id"]]["terminal_cause"] == "natural_exit"
        print("✅ Background task completion persists bounded file output")

        launch_marker = os.path.join(root, "idempotent-launch.txt")
        idempotency_key = __import__("hashlib").sha256(b"one tool call").hexdigest()
        launch_command = f"printf x >> {launch_marker!r}"
        first_launch = await manager.start(
            launch_command,
            timeout_ms=2_000,
            idempotency_key=idempotency_key,
        )
        replayed_launch = await manager.start(
            launch_command,
            timeout_ms=2_000,
            idempotency_key=idempotency_key,
        )
        assert first_launch["task_id"] == replayed_launch["task_id"]
        await manager.wait(first_launch["task_id"])
        assert open(launch_marker, encoding="utf-8").read() == "x"
        try:
            await manager.start(
                "printf y",
                timeout_ms=2_000,
                idempotency_key=idempotency_key,
            )
            raise AssertionError("Changed command reused a process idempotency key")
        except ValueError as error:
            assert "different arguments" in str(error)
        print("✅ Replayed process launches return the same handle without rerunning")

        replayed_events = []
        replay_manager = BackgroundTaskManager(
            store, "session-a", root, on_complete=replayed_events.append,
        )
        await asyncio.sleep(0)
        assert len(replayed_events) == 2
        replay_manager.acknowledge_completion(task["task_id"])
        replay_manager.acknowledge_completion(first_launch["task_id"])
        acknowledged_events = []
        BackgroundTaskManager(
            store, "session-a", root, on_complete=acknowledged_events.append,
        )
        await asyncio.sleep(0)
        assert not acknowledged_events
        print("✅ Unacknowledged completion replays once and acknowledged events stay quiet")

        stop_task = await manager.start("sleep 10", timeout_ms=5_000)
        stopped, stopped_again = await asyncio.gather(
            manager.stop(stop_task["task_id"]),
            manager.stop(stop_task["task_id"]),
        )
        assert stopped["status"] == "cancelled", stopped
        assert stopped["terminal_cause"] == "user_stop"
        assert stopped_again["status"] == "cancelled", stopped_again
        assert len(events) == 2, "user cancellation must suppress completion wake"
        print("✅ Stop terminates the owned process without completion notification")

        ephemeral = await manager.start(
            "sleep 0.1",
            timeout_ms=2_000,
            background_visible=False,
            notify_completion=False,
        )
        assert not any(
            task["task_id"] == ephemeral["task_id"]
            for task in manager.list_tasks()
        )
        manager.promote(ephemeral["task_id"])
        assert any(
            task["task_id"] == ephemeral["task_id"]
            for task in manager.list_tasks()
        )
        await manager.wait(ephemeral["task_id"])
        manager.forget(ephemeral["task_id"], delete_output=True)
        assert ("session-a", ephemeral["task_id"]) not in store.records
        print("✅ Foreground tasks promote to visible handles and clean up on completion")

        store.save_process_task("session-d", root, {
            "schema_version": "1.0",
            "task_id": "b87654321",
            "type": "local_bash",
            "status": "completed",
            "background_visible": False,
            "notify_completion": False,
        })
        hidden_events = []
        hidden_manager = BackgroundTaskManager(
            store, "session-d", root, on_complete=hidden_events.append,
        )
        await asyncio.sleep(0)
        assert not hidden_events
        assert not hidden_manager.list_tasks()
        print("✅ Unpromoted foreground tasks stay hidden and do not wake after restart")

        limited = BackgroundTaskManager(
            store,
            "session-b",
            root,
            max_output_bytes=8,
        )
        limited_task = await limited.start(
            "printf '0123456789'; sleep 2",
            timeout_ms=3_000,
        )
        limited_result = await limited.wait(limited_task["task_id"])
        assert limited_result["status"] == "failed", limited_result
        assert limited_result["output_truncated"] is True
        assert limited_result["output_bytes"] == 8
        with open(limited_result["output_file"], "rb") as output:
            assert output.read() == b"01234567"
        print("✅ Output cap terminates the process and keeps the bounded prefix")

        monitor_events = []
        monitor = BackgroundTaskManager(
            store, "session-monitor", root, on_monitor_event=monitor_events.append,
        )
        monitored = await monitor.start(
            "printf 'first event\\n'; printf 'second event\\n'",
            timeout_ms=2_000,
            task_type="monitor",
            on_output=monitor_events.append,
        )
        await monitor.wait(monitored["task_id"])
        assert [event["message"] for event in monitor_events] == [
            "first event", "second event",
        ]
        replayed_monitor_events = []
        monitor_restart = BackgroundTaskManager(
            store,
            "session-monitor",
            root,
            on_monitor_event=replayed_monitor_events.append,
        )
        assert [event["event_id"] for event in replayed_monitor_events] == [
            event["event_id"] for event in monitor_events
        ]
        for event in replayed_monitor_events:
            monitor_restart.acknowledge_monitor_event(event["event_id"])
        assert not store.list_pending_process_events("session-monitor", root)
        after_ack = []
        BackgroundTaskManager(
            store, "session-monitor", root, on_monitor_event=after_ack.append,
        )
        assert not after_ack
        print("✅ Monitor events replay after restart and stop replay after acknowledgement")

        previous_monitor_rate = background_tasks.MAX_MONITOR_EVENTS_PER_SECOND
        background_tasks.MAX_MONITOR_EVENTS_PER_SECOND = 100
        batched_events = []
        batched_monitor = BackgroundTaskManager(
            store,
            "session-monitor-batched",
            root,
            on_monitor_event=batched_events.append,
        )
        batched_task = await batched_monitor.start(
            "i=0; while [ \"$i\" -lt 25 ]; do printf 'event-%s\\n' \"$i\"; i=$((i + 1)); done",
            timeout_ms=2_000,
            task_type="monitor",
            on_output=batched_events.append,
        )
        await batched_monitor.wait(batched_task["task_id"])
        background_tasks.MAX_MONITOR_EVENTS_PER_SECOND = previous_monitor_rate
        assert len(batched_events) == 20
        for event in list(batched_events):
            batched_monitor.acknowledge_monitor_event(event["event_id"])
        assert len(batched_events) == 25
        for event in batched_events[20:]:
            batched_monitor.acknowledge_monitor_event(event["event_id"])
        assert not store.list_pending_process_events("session-monitor-batched", root)
        print("✅ Monitor outbox drains bounded pages without losing later events")

        queued_monitor_event = asyncio.Event()
        queued_monitor_events = []

        def capture_queued_event(event):
            queued_monitor_events.append(event)
            queued_monitor_event.set()

        cancellable_monitor = BackgroundTaskManager(
            store,
            "session-monitor-cancel",
            root,
            on_monitor_event=capture_queued_event,
        )
        running_monitor = await cancellable_monitor.start(
            "printf 'queued event\\n'; exec sleep 10",
            timeout_ms=5_000,
            task_type="monitor",
            on_output=capture_queued_event,
        )
        await asyncio.wait_for(queued_monitor_event.wait(), timeout=2)
        stopped_monitor = await cancellable_monitor.stop(running_monitor["task_id"])
        assert stopped_monitor["status"] == "cancelled"
        assert not store.list_pending_process_events("session-monitor-cancel", root)
        after_cancel_events = []
        BackgroundTaskManager(
            store,
            "session-monitor-cancel",
            root,
            on_monitor_event=after_cancel_events.append,
        )
        assert not after_cancel_events
        print("✅ Stopping a Monitor discards queued events and prevents a later wake")

        shutdown_event_ready = asyncio.Event()
        shutdown_events = []
        shutdown_completions = []

        def capture_shutdown_event(event):
            shutdown_events.append(event)
            shutdown_event_ready.set()

        shutdown_monitor = BackgroundTaskManager(
            store,
            "session-monitor-shutdown",
            root,
            on_complete=shutdown_completions.append,
            on_monitor_event=capture_shutdown_event,
        )
        shutdown_task = await shutdown_monitor.start(
            "printf 'preserve across shutdown\\n'; exec sleep 10",
            timeout_ms=10_000,
            task_type="monitor",
            on_output=capture_shutdown_event,
        )
        await asyncio.wait_for(shutdown_event_ready.wait(), timeout=2)
        await shutdown_monitor.close()
        assert store.get_process_task(
            "session-monitor-shutdown", root, shutdown_task["task_id"],
        )["terminal_cause"] == "owner_ended"
        replay_after_shutdown = []
        shutdown_restart = BackgroundTaskManager(
            store,
            "session-monitor-shutdown",
            root,
            on_complete=shutdown_completions.append,
            on_monitor_event=replay_after_shutdown.append,
        )
        assert [event["message"] for event in replay_after_shutdown] == [
            "preserve across shutdown",
        ]
        assert not shutdown_completions
        shutdown_restart.acknowledge_monitor_event(
            replay_after_shutdown[0]["event_id"],
        )
        print("✅ Shutdown preserves captured Monitor events without waking a cancelled monitor")

        status_wait_calls = []
        notification_manager = BackgroundTaskManager(
            store, "session-mcp-status-notification", root,
        )
        status_polls = 0

        async def poll_after_notification(_task_id):
            nonlocal status_polls
            status_polls += 1
            return type("RemoteTask", (), {
                "status": "working" if status_polls == 1 else "completed",
                "pollInterval": 30_000,
            })()

        async def wake_on_status(_task_id, timeout_seconds):
            status_wait_calls.append(timeout_seconds)

        notification_task = await notification_manager.start_remote_mcp_task(
            server_name="fake-server",
            remote_tool_name="status_operation",
            description="notification-assisted polling",
            timeout_ms=2_000,
            owner_agent_id=None,
            idempotency_key="remote-status-notification",
            request_hash=__import__("hashlib").sha256(b"status notification").hexdigest(),
            start_task=lambda: asyncio.sleep(0, result=type("RemoteTask", (), {
                "taskId": "remote-status", "status": "working", "ttl": None,
                "pollInterval": 30_000,
            })()),
            poll_task=poll_after_notification,
            fetch_result=lambda _task_id: asyncio.sleep(0, result=type("RemoteResult", (), {
                "content": [{"text": "notified"}], "isError": False,
            })()),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "cancelled",
            })()),
            result_to_text=lambda result: "\n".join(
                item["text"] for item in result.content
            ),
            wait_status=wake_on_status,
        )
        notified_result = await notification_manager.wait(notification_task["task_id"])
        assert notified_result["status"] == "completed", notified_result
        assert status_wait_calls == [30], status_wait_calls
        await notification_manager.close()
        print("✅ MCP status notifications wake polling; poll interval remains the fallback")

        remote_events = []
        remote_manager = BackgroundTaskManager(
            store, "session-mcp-task", root, on_complete=remote_events.append,
        )
        remote_task = await remote_manager.start_remote_mcp_task(
            server_name="fake-server",
            remote_tool_name="slow_operation",
            description="fake remote task",
            timeout_ms=2_000,
            owner_agent_id=None,
            idempotency_key="remote-task-completion",
            request_hash=__import__("hashlib").sha256(b"remote task").hexdigest(),
            start_task=lambda: asyncio.sleep(0, result=type("RemoteTask", (), {
                "taskId": "remote-1", "status": "working", "ttl": 60_000,
                "pollInterval": 1,
            })()),
            poll_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "completed", "pollInterval": 1,
            })()),
            fetch_result=lambda _task_id: asyncio.sleep(0, result=type("RemoteResult", (), {
                "content": [{"text": "remote result"}], "isError": False,
            })()),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "cancelled",
            })()),
            result_to_text=lambda result: "\n".join(
                item["text"] for item in result.content
            ),
        )
        completed_remote = await remote_manager.wait(remote_task["task_id"])
        assert completed_remote["status"] == "completed", completed_remote
        persisted_remote = remote_manager._records[remote_task["task_id"]]
        assert persisted_remote["remote_task_id"] == "remote-1"
        assert persisted_remote["remote_ttl"] == 60_000
        with open(completed_remote["output_file"], encoding="utf-8") as output:
            assert output.read() == "remote result"
        assert remote_events[-1]["event_id"] == f"{remote_task['task_id']}:completion:1"
        print("✅ Remote MCP Tasks persist bounded results and stable completion events")

        input_manager = BackgroundTaskManager(
            store, "session-mcp-input-required", root,
        )
        input_polls = []
        task_updates = []
        task_input_request = type("ElicitRequest", (), {
            "mode": "form",
            "message": "Confirm this operation?",
            "requested_schema": {
                "type": "object",
                "properties": {"confirmed": {"type": "boolean"}},
                "required": ["confirmed"],
            },
        })()

        async def poll_input_task(task_id):
            input_polls.append(task_id)
            if len(input_polls) == 1:
                return type("RemoteTask", (), {
                    "status": "input_required",
                    "input_requests": {"confirm": task_input_request},
                    "pollInterval": 1,
                })()
            return type("RemoteTask", (), {
                "status": "completed",
                "result": type("RemoteResult", (), {
                    "content": [{"text": "input accepted"}],
                    "isError": False,
                })(),
            })()

        async def update_input_task(task_id, responses):
            task_updates.append((task_id, responses))

        async def answer_task_input(requests):
            assert requests == {"confirm": task_input_request}
            return {"confirm": {"action": "accept", "content": {"confirmed": True}}}

        input_remote = await input_manager.start_remote_mcp_task(
            server_name="fake-server",
            remote_tool_name="confirm_operation",
            description="remote task that asks for form input",
            timeout_ms=2_000,
            owner_agent_id=None,
            idempotency_key="remote-task-input-required",
            request_hash=__import__("hashlib").sha256(b"remote task input").hexdigest(),
            start_task=lambda: asyncio.sleep(0, result=type("RemoteTask", (), {
                "taskId": "remote-input", "status": "working", "ttl": 60_000,
                "pollInterval": 1,
            })()),
            poll_task=poll_input_task,
            fetch_result=lambda _task_id: asyncio.sleep(0, result=None),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=None),
            update_task=update_input_task,
            input_request_handler=answer_task_input,
            result_to_text=lambda result: result.content[0]["text"],
        )
        completed_input_task = await input_manager.wait(input_remote["task_id"])
        assert completed_input_task["status"] == "completed", completed_input_task
        assert input_polls == ["remote-input", "remote-input"]
        assert task_updates == [(
            "remote-input",
            {"confirm": {"action": "accept", "content": {"confirmed": True}}},
        )]
        with open(completed_input_task["output_file"], encoding="utf-8") as output:
            assert output.read() == "input accepted"
        print("✅ Remote MCP Task input is presented, updated, and completed without replay")

        cancel_remote_manager = BackgroundTaskManager(
            store, "session-mcp-cancel", root,
        )
        poll_started = asyncio.Event()
        finish_remote = asyncio.Event()
        cancellation_requested = asyncio.Event()

        async def wait_for_remote_result(_task_id):
            poll_started.set()
            waiters = [asyncio.create_task(finish_remote.wait()), asyncio.create_task(cancellation_requested.wait())]
            _finished, pending = await asyncio.wait(
                waiters,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in pending:
                waiter.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            return type("RemoteTask", (), {
                "status": "cancelled" if cancellation_requested.is_set() else "completed",
            })()

        async def request_remote_cancel(_task_id):
            cancellation_requested.set()
            return type("CancelAck", (), {})()

        cancel_remote = await cancel_remote_manager.start_remote_mcp_task(
            server_name="fake-server",
            remote_tool_name="slow_operation",
            description="cancel confirmed remote task",
            timeout_ms=2_000,
            owner_agent_id=None,
            idempotency_key="remote-task-cancel",
            request_hash=__import__("hashlib").sha256(b"remote cancel").hexdigest(),
            start_task=lambda: asyncio.sleep(0, result=type("RemoteTask", (), {
                "taskId": "remote-cancel", "status": "working", "ttl": 60_000,
                "pollInterval": 1,
            })()),
            poll_task=wait_for_remote_result,
            fetch_result=lambda _task_id: asyncio.sleep(0, result=type("RemoteResult", (), {
                "content": [], "isError": False,
            })()),
            cancel_task=request_remote_cancel,
            result_to_text=lambda _result: "",
        )
        await asyncio.wait_for(poll_started.wait(), timeout=1)
        stopped_remote = await cancel_remote_manager.stop(cancel_remote["task_id"])
        assert stopped_remote["status"] == "cancelled", stopped_remote
        assert stopped_remote["terminal_cause"] == "user_stop"
        print("✅ Confirmed remote MCP cancellation suppresses completion")

        ignored_cancel_manager = BackgroundTaskManager(
            store, "session-mcp-cancel-ignored", root,
            on_complete=remote_events.append,
        )
        ignored_poll_started = asyncio.Event()
        finish_ignored_remote = asyncio.Event()

        async def wait_for_ignored_result(_task_id):
            ignored_poll_started.set()
            await finish_ignored_remote.wait()
            return type("RemoteTask", (), {"status": "completed"})()

        ignored_remote = await ignored_cancel_manager.start_remote_mcp_task(
            server_name="fake-server",
            remote_tool_name="slow_operation",
            description="unconfirmed remote cancellation",
            timeout_ms=2_000,
            owner_agent_id=None,
            idempotency_key="remote-task-cancel-ignored",
            request_hash=__import__("hashlib").sha256(b"remote ignored").hexdigest(),
            start_task=lambda: asyncio.sleep(0, result=type("RemoteTask", (), {
                "taskId": "remote-ignored", "status": "working", "ttl": 60_000,
                "pollInterval": 1,
            })()),
            poll_task=wait_for_ignored_result,
            fetch_result=lambda _task_id: asyncio.sleep(0, result=type("RemoteResult", (), {
                "content": [], "isError": False,
            })()),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "working",
            })()),
            result_to_text=lambda _result: "",
        )
        await asyncio.wait_for(ignored_poll_started.wait(), timeout=1)
        unconfirmed = await ignored_cancel_manager.stop(ignored_remote["task_id"])
        assert unconfirmed["status"] == "cancel_requested", unconfirmed
        finish_ignored_remote.set()
        final_ignored = await ignored_cancel_manager.wait(ignored_remote["task_id"])
        assert final_ignored["status"] == "cancel_failed", final_ignored
        assert ignored_cancel_manager._records[
            ignored_remote["task_id"]
        ]["completion_suppressed"] is True
        print("✅ Ignored remote cancellation stays visible and never wakes the agent")

        ttl_cancelled = []
        ttl_manager = BackgroundTaskManager(
            store, "session-mcp-expired", root,
            on_complete=remote_events.append,
        )
        expired_remote = await ttl_manager.start_remote_mcp_task(
            server_name="fake-server",
            remote_tool_name="slow_operation",
            description="expired remote result",
            timeout_ms=2_000,
            owner_agent_id=None,
            idempotency_key="remote-task-expired",
            request_hash=__import__("hashlib").sha256(b"remote expired").hexdigest(),
            start_task=lambda: asyncio.sleep(0, result=type("RemoteTask", (), {
                "taskId": "remote-expired", "status": "working", "ttl": 60_000,
                "pollInterval": 1,
            })()),
            poll_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "working", "pollInterval": 1,
            })()),
            fetch_result=lambda _task_id: asyncio.sleep(0, result=None),
            cancel_task=lambda task_id: asyncio.sleep(0, result=ttl_cancelled.append(task_id) or type(
                "RemoteTask", (), {"status": "cancelled"},
            )()),
            result_to_text=lambda _result: "",
        )
        ttl_record = ttl_manager._records[expired_remote["task_id"]]
        ttl_record["remote_expires_at"] = time.time() - 1
        ttl_manager._save(ttl_record)
        expired_result = await ttl_manager.wait(expired_remote["task_id"])
        assert expired_result["status"] == "orphaned", expired_result
        assert "retention expired" in expired_result["error"]
        assert ttl_cancelled == ["remote-expired"]
        print("✅ Expired remote task retention becomes an orphan with best-effort cancel")

        shutdown_remote_events = []
        shutdown_remote_manager = BackgroundTaskManager(
            store, "session-mcp-shutdown", root,
            on_complete=shutdown_remote_events.append,
        )
        shutdown_poll_started = asyncio.Event()
        shutdown_poll_wait = asyncio.Event()

        async def wait_for_shutdown_result(_task_id):
            shutdown_poll_started.set()
            await shutdown_poll_wait.wait()
            return type("RemoteTask", (), {"status": "working"})()

        shutdown_remote = await shutdown_remote_manager.start_remote_mcp_task(
            server_name="fake-server",
            remote_tool_name="slow_operation",
            description="owner shutdown remote task",
            timeout_ms=2_000,
            owner_agent_id=None,
            idempotency_key="remote-task-shutdown",
            request_hash=__import__("hashlib").sha256(b"remote shutdown").hexdigest(),
            start_task=lambda: asyncio.sleep(0, result=type("RemoteTask", (), {
                "taskId": "remote-shutdown", "status": "working", "ttl": None,
                "pollInterval": 1,
            })()),
            poll_task=wait_for_shutdown_result,
            fetch_result=lambda _task_id: asyncio.sleep(0, result=None),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "working",
            })()),
            result_to_text=lambda _result: "",
        )
        await asyncio.wait_for(shutdown_poll_started.wait(), timeout=1)
        await shutdown_remote_manager.close()
        shutdown_record = shutdown_remote_manager._records[shutdown_remote["task_id"]]
        assert shutdown_record["status"] == "cancel_failed", shutdown_record
        assert shutdown_record["terminal_cause"] == "owner_ended"
        assert shutdown_record["completion_suppressed"] is True
        assert not shutdown_remote_events
        print("✅ Owner shutdown records unconfirmed remote cancellation without waking")

        recovered_remote_events = []
        recoverable_id = "bmcp-recoverable"
        recoverable_output = os.path.join(root, f"{recoverable_id}.log")
        store.save_process_task("session-mcp-restart", root, {
            "schema_version": "1.0",
            "task_id": recoverable_id,
            "type": "remote_mcp",
            "status": "running",
            "server_name": "fake-server",
            "remote_task_id": "durable-after-restart",
            "remote_expires_at": time.time() + 60,
            "deadline": time.time() + 10,
            "output_file": recoverable_output,
            "output_limit": 1024,
            "output_bytes": 0,
            "output_truncated": False,
            "completion_event_id": f"{recoverable_id}:completion:1",
            "completion_sequence": 1,
            "completion_acknowledged": False,
            "completion_suppressed": False,
        })
        recovery_manager = BackgroundTaskManager(
            store, "session-mcp-restart", root,
            on_complete=recovered_remote_events.append,
        )
        assert recovery_manager._records[recoverable_id]["status"] == "orphaned"
        assert recovery_manager._records[recoverable_id]["remote_recoverable"] is True
        recovered_count = recovery_manager.recover_remote_mcp_tasks(
            "fake-server",
            poll_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "completed", "pollInterval": 1,
            })()),
            fetch_result=lambda _task_id: asyncio.sleep(0, result=type("RemoteResult", (), {
                "content": [{"text": "recovered after restart"}], "isError": False,
            })()),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "cancelled",
            })()),
            result_to_text=lambda result: "\n".join(
                item["text"] for item in result.content
            ),
        )
        assert recovered_count == 1
        recovered_result = await recovery_manager.wait(recoverable_id)
        assert recovered_result["status"] == "completed", recovered_result
        with open(recoverable_output, encoding="utf-8") as output:
            assert output.read() == "recovered after restart"
        assert recovered_remote_events[-1]["event_id"] == f"{recoverable_id}:completion:1"
        print("✅ Unexpired remote MCP tasks recover after manager restart")

        retry_id = "bmcp-retry"
        store.save_process_task("session-mcp-retry", root, {
            "schema_version": "1.0",
            "task_id": retry_id,
            "type": "remote_mcp",
            "status": "running",
            "server_name": "fake-server",
            "remote_task_id": "temporarily-unreachable",
            "remote_expires_at": time.time() + 60,
            "deadline": time.time() + 10,
            "output_file": os.path.join(root, f"{retry_id}.log"),
            "output_limit": 1024,
            "completion_event_id": f"{retry_id}:completion:1",
            "completion_sequence": 1,
            "completion_acknowledged": False,
            "completion_suppressed": False,
        })
        retry_events = []
        retry_manager = BackgroundTaskManager(
            store, "session-mcp-retry", root, on_complete=retry_events.append,
        )

        async def unavailable_remote(_task_id):
            raise ConnectionError("temporary transport loss")

        assert retry_manager.recover_remote_mcp_tasks(
            "fake-server",
            poll_task=unavailable_remote,
            fetch_result=lambda _task_id: asyncio.sleep(0, result=None),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=None),
            result_to_text=lambda _result: "",
        ) == 1
        first_orphan = await retry_manager.wait(retry_id)
        assert first_orphan["status"] == "orphaned", first_orphan
        assert retry_events[-1]["event_id"] == f"{retry_id}:completion:1"
        assert retry_manager.recover_remote_mcp_tasks(
            "fake-server",
            poll_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "completed", "pollInterval": 1,
            })()),
            fetch_result=lambda _task_id: asyncio.sleep(0, result=type("RemoteResult", (), {
                "content": [{"text": "recovered after temporary loss"}],
                "isError": False,
            })()),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=type("RemoteTask", (), {
                "status": "cancelled",
            })()),
            result_to_text=lambda result: "\n".join(
                item["text"] for item in result.content
            ),
        ) == 1
        final_retry = await retry_manager.wait(retry_id)
        assert final_retry["status"] == "completed", final_retry
        assert [event["event_id"] for event in retry_events] == [
            f"{retry_id}:completion:1",
            f"{retry_id}:completion:2",
        ]
        print("✅ Remote MCP recovery advances completion sequence without dedup collision")

        expired_id = "bmcp-expired"
        store.save_process_task("session-mcp-restart", root, {
            "schema_version": "1.0",
            "task_id": expired_id,
            "type": "remote_mcp",
            "status": "running",
            "server_name": "fake-server",
            "remote_task_id": "expired-after-restart",
            "remote_expires_at": time.time() - 1,
            "deadline": time.time() + 10,
            "output_file": os.path.join(root, f"{expired_id}.log"),
            "output_limit": 1024,
            "completion_event_id": f"{expired_id}:completion:1",
            "completion_sequence": 1,
            "completion_acknowledged": False,
            "completion_suppressed": False,
        })
        expired_recovery_manager = BackgroundTaskManager(
            store, "session-mcp-restart", root,
        )
        assert expired_recovery_manager._records[expired_id]["status"] == "orphaned"
        assert expired_recovery_manager._records[expired_id]["remote_recoverable"] is False
        assert expired_recovery_manager.recover_remote_mcp_tasks(
            "fake-server",
            poll_task=lambda _task_id: asyncio.sleep(0, result=None),
            fetch_result=lambda _task_id: asyncio.sleep(0, result=None),
            cancel_task=lambda _task_id: asyncio.sleep(0, result=None),
            result_to_text=lambda _result: "unexpected",
        ) == 0
        print("✅ Expired remote MCP tasks stay orphaned and are not polled")

        stale_task_id = "b12345678"
        store.save_process_task("session-c", root, {
            "schema_version": "1.0",
            "task_id": stale_task_id,
            "type": "local_bash",
            "status": "running",
            "description": "stale process record",
            "owner_agent_id": None,
            "started_at": 1.0,
            "output_file": os.path.join(root, "missing.log"),
        })
        recovered = BackgroundTaskManager(store, "session-c", root)
        stale = recovered.list_tasks()[0]
        assert stale["status"] == "orphaned", stale
        assert "could not be verified" in stale["error"]
        print("✅ Restart marks unverifiable live records orphaned")

        retention_manager = BackgroundTaskManager(
            store, "session-retention", root,
        )
        retention_directory = retention_manager._output_directory()
        expired_output = os.path.join(retention_directory, "bexpired01.log")
        pending_output = os.path.join(retention_directory, "bpending01.log")
        for path in (expired_output, pending_output):
            with open(path, "w", encoding="utf-8") as output:
                output.write("retained test output")
        old_end = time.time() - 31 * 86_400
        common_record = {
            "schema_version": "1.0",
            "type": "local_bash",
            "status": "completed",
            "owner_agent_id": None,
            "ended_at": old_end,
            "background_visible": True,
            "notify_completion": True,
            "completion_suppressed": False,
        }
        store.save_process_task("session-retention", root, {
            **common_record,
            "task_id": "bexpired01",
            "output_file": expired_output,
            "completion_acknowledged": True,
        })
        store.save_process_task("session-retention", root, {
            **common_record,
            "task_id": "bpending01",
            "output_file": pending_output,
            "completion_acknowledged": False,
        })
        previous_retention = os.environ.get("AGENT_BACKGROUND_TASK_RETENTION_DAYS")
        os.environ["AGENT_BACKGROUND_TASK_RETENTION_DAYS"] = "30"
        try:
            pruned_manager = BackgroundTaskManager(
                store, "session-retention", root,
            )
            assert store.get_process_task("session-retention", root, "bexpired01") is None
            assert not os.path.exists(expired_output)
            assert store.get_process_task("session-retention", root, "bpending01") is not None
            assert os.path.exists(pending_output)
        finally:
            if previous_retention is None:
                os.environ.pop("AGENT_BACKGROUND_TASK_RETENTION_DAYS", None)
            else:
                os.environ["AGENT_BACKGROUND_TASK_RETENTION_DAYS"] = previous_retention
        print("✅ Retention prunes acknowledged old output but preserves unacknowledged records")

        await manager.close()
        await replay_manager.close()
        await limited.close()
        await recovered.close()
        await hidden_manager.close()
        await monitor.close()
        await monitor_restart.close()
        await batched_monitor.close()
        await cancellable_monitor.close()
        await retention_manager.close()
        await pruned_manager.close()
        await shutdown_restart.close()
        await notification_manager.close()
        await remote_manager.close()
        await cancel_remote_manager.close()
        await ignored_cancel_manager.close()
        await ttl_manager.close()
        await recovery_manager.close()
        await expired_recovery_manager.close()
        await retry_manager.close()


asyncio.run(main())
