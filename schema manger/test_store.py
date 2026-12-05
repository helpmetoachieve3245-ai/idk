"""test_store.py — no network. Verifies append-only log + DAG + plan."""
import hashlib
import os
import sqlite3
import stat
import tempfile
from pathlib import Path

from store import Store


def main():
    tmp = tempfile.mkdtemp()
    db = os.path.join(tmp, "test.db")
    store = Store(db)
    sid = "test-session"
    assert stat.S_IMODE(os.stat(db).st_mode) & 0o077 == 0
    print("✅ Store database is owner-only OK")

    # ── 1. Append messages ──
    m1 = store.append_message(sid, "user", "hello world")
    m2 = store.append_message(sid, "assistant", "hi there")
    m3 = store.append_message(sid, "user", "how are you?")
    assert store.count_messages(sid) == 3
    print("✅ Append messages OK")

    sessions = store.list_sessions()
    assert len(sessions) == 1
    assert sessions[0]["session_id"] == sid
    assert sessions[0]["message_count"] == 3
    assert sessions[0]["title"] == "hello world"
    assert store.get_session_messages(sid, limit=3)[0]["content"] == "hello world"
    # A bounded tail may discard an incomplete assistant/tool round.
    assert [row["content"] for row in store.get_session_messages(sid, limit=2)] == [
        "how are you?",
    ]
    print("✅ Session list and bounded transcript restore OK")

    # ── 2. get_message ──
    row = store.get_message(m2)
    assert row["role"] == "assistant"
    assert row["content"] == "hi there"
    print("✅ get_message OK")

    # ── 3. Summary with source pointers ──
    s1 = store.append_summary(
        sid, 0, "User greeted and asked about assistant",
        source_msg_ids=[m1, m2, m3],
    )
    root = store.get_root_summary(sid)
    assert root["id"] == s1
    assert root["depth"] == 0
    print("✅ Append summary OK")

    # ── 4. Expand recovers originals byte-for-byte ──
    originals = store.expand(s1)
    assert len(originals) == 3
    assert originals[0]["content"] == "hello world"
    assert originals[1]["content"] == "hi there"
    assert originals[2]["content"] == "how are you?"
    print("✅ Expand summary → originals OK")

    # ── 5. Two-level DAG (summary of summaries) ──
    s2 = store.append_summary(
        sid, 1, "Meta-summary covering the greeting exchange",
        source_summary_ids=[s1],
    )
    root2 = store.get_root_summary(sid)
    assert root2["id"] == s2
    assert root2["depth"] == 1
    # Expanding the root reaches all original messages
    deep = store.expand(s2)
    assert len(deep) == 3
    assert deep[0]["content"] == "hello world"
    print("✅ Two-level DAG expand OK")

    # ── 6. Plan save + load ──
    store.save_plan(
        sid,
        objective="Test the store",
        items=[
            {"content": "read code", "status": "completed"},
            {"content": "write test", "status": "in_progress"},
            {"content": "run test", "status": "pending"},
        ],
        focus="write test",
    )
    plan = store.get_plan(sid)
    assert plan["objective"] == "Test the store"
    assert len(plan["items"]) == 3
    assert plan["items"][1]["status"] == "in_progress"
    assert plan["focus"] == "write test"
    print("✅ Plan save/get OK")

    # ── 7. Plan persists across reopen ──
    store.close()
    store = Store(db)
    plan = store.get_plan(sid)
    assert plan is not None
    assert plan["objective"] == "Test the store"
    print("✅ Plan persists across reopen OK")

    # ── 8. Messages also persist ──
    assert store.count_messages(sid) == 3
    print("✅ Messages persist across reopen OK")

    catalog_snapshot = {
        "schema_version": "1.0",
        "server_identity": "tracker",
        "protocol_generation": "legacy-session-v1",
        "catalog_revision": 1,
        "capabilities": ["tools"],
        "instructions": "Untrusted server guidance.",
        "descriptors": [{
            "tool_name": "mcp__tracker__list_issues",
            "remote_name": "list_issues",
            "description": "List issues.",
            "input_schema": {
                "type": "object",
                "properties": {"state": {"type": "string"}},
            },
        }],
    }
    store.save_mcp_catalog_snapshot(tmp, "tracker", catalog_snapshot)
    store.close()
    store = Store(db)
    cached_catalogs = store.get_mcp_catalog_snapshots(tmp)
    assert len(cached_catalogs) == 1
    assert cached_catalogs[0]["descriptors"] == catalog_snapshot["descriptors"]
    assert cached_catalogs[0]["stale"] is False
    assert store.get_mcp_catalog_snapshots(tmp + "-other") == []
    assert store.mark_mcp_catalogs_stale(tmp) == 1
    assert store.get_mcp_catalog_snapshots(tmp)[0]["stale"] is True
    assert store.mark_mcp_catalog_stale(tmp, "tracker", "TimeoutError")
    assert store.get_mcp_catalog_snapshots(tmp)[0]["last_error"] == "TimeoutError"
    try:
        store.save_mcp_catalog_snapshot(
            tmp, "tracker", {**catalog_snapshot, "server_identity": "other-server"},
        )
        raise AssertionError("Catalog identity must match its configured server ID")
    except ValueError:
        pass
    try:
        store.save_mcp_catalog_snapshot(
            tmp, "tracker", {**catalog_snapshot, "access_token": "must-not-store"},
        )
        raise AssertionError("Credential fields must not enter the MCP catalog")
    except ValueError:
        pass
    with store.db:
        store.db.execute(
            "UPDATE mcp_catalog_snapshots SET payload = ? "
            "WHERE project_root = ? AND server_name = ?",
            ("tampered", os.path.realpath(os.path.abspath(tmp)), "tracker"),
        )
    assert store.get_mcp_catalog_snapshots(tmp) == []
    print("✅ MCP catalogs persist by project, verify hashes, and mark stale without secrets")

    # ── 8a. Task lifecycle events persist separately from conversation text ──
    task_event = {
        "schema_version": "1.0",
        "type": "task_lifecycle",
        "event_id": "event-1",
        "run_id": "run-1",
        "attempt_id": "attempt-1",
        "task_id": "worker-a",
        "status": "succeeded",
        "needs": [],
        "occurred_at": 123.0,
        "model_id": None,
        "duration_ms": 12,
    }
    store.append_task_event(sid, "run-1", task_event)
    store.save_task_run(sid, "run-1", tmp, {
        "schema_version": "1.0",
        "run_id": "run-1",
        "status": "completed",
    })
    store.close()
    store = Store(db)
    assert store.get_task_events(sid, "run-1") == [task_event]
    assert store.get_task_run("run-1", tmp) == {
        "schema_version": "1.0",
        "run_id": "run-1",
        "status": "completed",
    }
    process_task = {
        "schema_version": "1.0",
        "task_id": "b12345678",
        "type": "local_bash",
        "status": "running",
        "output_file": os.path.join(tmp, "output.log"),
    }
    store.save_process_task(sid, tmp, process_task)
    assert store.get_process_task(sid, tmp, "b12345678") == process_task
    assert store.get_process_task(sid, os.path.join(tmp, "other-project"), "b12345678") is None
    assert store.list_process_tasks(sid, tmp) == [process_task]
    process_claim = {
        **process_task,
        "task_id": "bclaim0001",
        "status": "queued",
        "idempotency_key": "tool-call-key",
    }
    request_hash = hashlib.sha256(b"same command").hexdigest()
    created, claimed = store.claim_process_task(
        sid, tmp, "tool-call-key", request_hash, process_claim,
    )
    assert created and claimed["task_id"] == "bclaim0001"
    created_again, existing = store.claim_process_task(
        sid, tmp, "tool-call-key", request_hash, {
            **process_claim, "task_id": "bclaim0002",
        },
    )
    assert not created_again and existing["task_id"] == "bclaim0001"
    try:
        store.claim_process_task(
            sid, tmp, "tool-call-key", hashlib.sha256(b"different command").hexdigest(),
            process_claim,
        )
        raise AssertionError("Process idempotency accepted changed arguments")
    except ValueError as error:
        assert "different arguments" in str(error)
    print("✅ Process launch claims deduplicate identical calls and reject changed input")
    tool_call_hash = hashlib.sha256(b"Write file A").hexdigest()
    assert store.claim_tool_execution(
        sid, tmp, "tool-call-1", "Write", tool_call_hash,
    ) == "claimed"
    assert store.claim_tool_execution(
        sid, tmp, "tool-call-1", "Write", tool_call_hash,
    ) == "running"
    try:
        store.claim_tool_execution(
            sid, tmp, "tool-call-1", "Write",
            hashlib.sha256(b"Write file B").hexdigest(),
        )
        raise AssertionError("Tool execution journal accepted changed arguments")
    except ValueError as error:
        assert "different tool arguments" in str(error)
    store.finish_tool_execution(sid, tmp, "tool-call-1", "uncertain")
    assert store.claim_tool_execution(
        sid, tmp, "tool-call-1", "Write", tool_call_hash,
    ) == "uncertain"
    assert store.list_uncertain_tool_executions(sid, tmp)[0]["tool_use_id"] == "tool-call-1"
    print("✅ Side-effect tool calls remain non-replayable after uncertain completion")
    crash_call_hash = hashlib.sha256(b"external effect before crash").hexdigest()
    assert store.claim_tool_execution(
        sid, tmp, "tool-call-crash-window", "Write", crash_call_hash,
    ) == "claimed"
    store.close()
    store = Store(db)
    assert store.claim_tool_execution(
        sid, tmp, "tool-call-crash-window", "Write", crash_call_hash,
    ) == "running"
    assert any(
        row["tool_use_id"] == "tool-call-crash-window"
        and row["state"] == "running"
        for row in store.list_uncertain_tool_executions(sid, tmp)
    )
    print("✅ Running side-effect journal survives reopen and blocks replay")
    for index in range(110):
        store.save_process_task(sid, tmp, {
            "schema_version": "1.0",
            "task_id": f"b{index:08x}",
            "type": "local_bash",
            "status": "completed",
            "output_file": os.path.join(tmp, f"output-{index}.log"),
        })
    assert len(store.list_process_tasks(sid, tmp, limit=None)) == 112
    descendant_record = {
        "schema_version": "1.0",
        "task_id": "bchild0001",
        "type": "monitor",
        "status": "running",
        "owner_agent_id": "child-agent",
        "parent_agent_id": None,
        "parent_session_id": "parent-session",
        "parent_session_chain": ["parent-session"],
        "owner_chain": ["child-agent"],
    }
    unrelated_record = {
        **descendant_record,
        "task_id": "bunrelated1",
        "parent_session_id": "other-parent",
        "parent_session_chain": ["other-parent"],
    }
    store.save_process_task("child-session", tmp, descendant_record)
    store.save_process_task("unrelated-session", tmp, unrelated_record)
    assert store.list_descendant_process_tasks("parent-session", tmp) == [
        descendant_record,
    ]
    print("✅ Parent process listing is scoped to persisted descendant ancestry")
    store.delete_process_task(sid, tmp, "b12345678")
    assert store.get_process_task(sid, tmp, "b12345678") is None
    print("✅ Process handles persist with session/project isolation")

    monitor_event = {
        "event_id": "monitor-task:output:1",
        "type": "monitor_output",
        "session_id": sid,
        "task_id": "monitor-task",
        "owner_agent_id": None,
        "message": "untrusted monitor output",
        "truncated": False,
        "dropped_before": 0,
        "untrusted": True,
    }
    store.append_process_event(sid, tmp, "monitor-task", monitor_event)
    store.append_process_event(sid, tmp, "monitor-task", monitor_event)
    pending_events = store.list_pending_process_events(sid, tmp)
    assert [row["event"] for row in pending_events] == [monitor_event]
    store.close()
    store = Store(db)
    pending_events = store.list_pending_process_events(sid, tmp)
    assert [row["event"] for row in pending_events] == [monitor_event]
    store.acknowledge_process_event(sid, tmp, monitor_event["event_id"])
    assert not store.list_pending_process_events(sid, tmp)
    print("✅ Monitor outbox persists, deduplicates, and acknowledges across reopen")

    second_monitor_event = {
        **monitor_event,
        "event_id": "monitor-task:output:2",
        "sequence": 2,
        "message": "second untrusted event",
    }
    store.append_process_event(sid, tmp, "monitor-task", second_monitor_event)
    completion_record = {
        "schema_version": "1.0",
        "task_id": "background-task",
        "type": "local_bash",
        "status": "completed",
        "owner_agent_id": None,
        "completion_event_id": "background-task:completion:1",
        "completion_acknowledged": False,
        "completion_suppressed": False,
    }
    store.save_process_task(sid, tmp, completion_record)
    completion_event = {
        "event_id": "background-task:completion:1",
        "type": "process_completed",
        "session_id": sid,
        "task_id": "background-task",
        "owner_agent_id": None,
        "sequence": 1,
    }
    events = [second_monitor_event, completion_event]
    wake = store.persist_process_wake(
        sid,
        tmp,
        None,
        events,
        lambda fresh: "Wake for " + ", ".join(event["event_id"] for event in fresh),
    )
    assert wake is not None and wake["state"] == "queued"
    assert set(wake["event_ids"]) == {
        second_monitor_event["event_id"], completion_event["event_id"],
    }
    assert not store.list_pending_process_events(sid, tmp)
    assert store.get_process_task(sid, tmp, "background-task")["completion_acknowledged"]
    duplicate_wake = store.persist_process_wake(
        sid,
        tmp,
        None,
        events,
        lambda fresh: "must not be persisted twice",
    )
    assert duplicate_wake is None
    assert len(store.list_process_wake_turns(sid, tmp)) == 1
    assert store.get_process_wake_cursor(sid, tmp, "monitor-task") == 0

    crash_session = "wake-crash-session"
    crash_monitor_event = {
        "event_id": "crash-monitor:output:1",
        "type": "monitor_output",
        "session_id": crash_session,
        "task_id": "crash-monitor",
        "owner_agent_id": None,
        "sequence": 1,
        "message": "retain source after failed wake transaction",
    }
    crash_completion_record = {
        "schema_version": "1.0",
        "task_id": "crash-completion",
        "type": "local_bash",
        "status": "completed",
        "owner_agent_id": None,
        "completion_event_id": "crash-completion:completion:1",
        "completion_acknowledged": False,
        "completion_suppressed": False,
    }
    crash_completion_event = {
        "event_id": "crash-completion:completion:1",
        "type": "process_completed",
        "session_id": crash_session,
        "task_id": "crash-completion",
        "owner_agent_id": None,
        "sequence": 1,
    }
    store.append_process_event(crash_session, tmp, "crash-monitor", crash_monitor_event)
    store.save_process_task(crash_session, tmp, crash_completion_record)
    store.db.execute(
        "CREATE TRIGGER fail_wake_receipt BEFORE INSERT ON process_wake_receipts "
        "WHEN NEW.event_id = 'crash-completion:completion:1' "
        "BEGIN SELECT RAISE(ABORT, 'injected wake persistence failure'); END",
    )
    try:
        store.persist_process_wake(
            crash_session,
            tmp,
            None,
            [crash_monitor_event, crash_completion_event],
            lambda _fresh: "injected wake",
        )
        raise AssertionError("Injected receipt failure should roll back the wake")
    except sqlite3.IntegrityError as error:
        assert "injected wake persistence failure" in str(error)
    store.db.execute("DROP TRIGGER fail_wake_receipt")
    assert store.list_process_wake_turns(crash_session, tmp) == []
    assert store.list_pending_process_events(crash_session, tmp)[0]["event"]["event_id"] == (
        crash_monitor_event["event_id"]
    )
    assert not store.get_process_task(
        crash_session, tmp, "crash-completion",
    )["completion_acknowledged"]
    assert store.db.execute(
        "SELECT COUNT(*) FROM process_wake_receipts WHERE event_id IN (?, ?)",
        (crash_monitor_event["event_id"], crash_completion_event["event_id"]),
    ).fetchone()[0] == 0
    recovered_wake = store.persist_process_wake(
        crash_session,
        tmp,
        None,
        [crash_monitor_event, crash_completion_event],
        lambda _fresh: "recovered wake",
    )
    assert recovered_wake is not None
    assert not store.list_pending_process_events(crash_session, tmp)
    assert store.get_process_task(
        crash_session, tmp, "crash-completion",
    )["completion_acknowledged"]
    print("✅ Injected wake transaction failure rolls back prompt, receipts, and source acknowledgements")

    first_gap_event = {
        **monitor_event,
        "event_id": "monitor-task:output:1",
        "sequence": 1,
        "message": "first untrusted event",
    }
    store.append_process_event(sid, tmp, "monitor-task", first_gap_event)
    gap_wake = store.persist_process_wake(
        sid, tmp, None, [first_gap_event], lambda _fresh: "close sequence gap",
    )
    assert gap_wake is not None
    assert store.get_process_wake_cursor(sid, tmp, "monitor-task") == 2
    assert store.db.execute(
        "SELECT COUNT(*) FROM process_wake_receipts WHERE task_id = ?",
        ("monitor-task",),
    ).fetchone()[0] == 0
    assert store.persist_process_wake(
        sid, tmp, None, [first_gap_event], lambda _fresh: "duplicate",
    ) is None
    budget_states = []
    for sequence in range(1, 8):
        budget_event = {
            "event_id": f"budget-task:output:{sequence}",
            "type": "monitor_output",
            "session_id": "budget-session",
            "task_id": "budget-task",
            "owner_agent_id": "budget-owner",
            "sequence": sequence,
            "message": f"event {sequence}",
        }
        budget_wake = store.persist_process_wake(
            "budget-session", tmp, "budget-owner", [budget_event],
            lambda fresh: fresh[0]["message"],
        )
        budget_states.append(budget_wake["state"])
    assert budget_states == ["queued"] * 6 + ["deferred"]
    deferred_wakes = store.list_process_wake_turns(
        "budget-session", tmp, states=("deferred",),
    )
    assert len(deferred_wakes) == 1 and deferred_wakes[0]["prompt"] == "event 7"
    assert store.claim_process_wake(wake["wake_id"])
    assert not store.claim_process_wake(wake["wake_id"])
    assert store.interrupt_unfinished_process_wakes(sid, tmp) == 2
    interrupted = store.list_process_wake_turns(sid, tmp, states=("interrupted",))
    assert interrupted[0]["prompt"] == wake["prompt"]
    print("✅ Wake prompt, receipts, and acknowledgements persist atomically and deduplicate")

    stoppable_event = {
        "event_id": "stoppable-monitor:output:1",
        "type": "monitor_output",
        "session_id": "stop-wake-session",
        "task_id": "stoppable-monitor",
        "owner_agent_id": None,
        "sequence": 1,
        "message": "do not wake after stop",
    }
    stoppable_wake = store.persist_process_wake(
        "stop-wake-session", tmp, None, [stoppable_event],
        lambda fresh: fresh[0]["message"],
    )
    assert stoppable_wake["state"] == "queued"
    assert store.suppress_process_wakes_for_task(
        "stop-wake-session", tmp, "stoppable-monitor",
    ) == 1
    assert not store.claim_process_wake(stoppable_wake["wake_id"])
    assert store.list_process_wake_turns(
        "stop-wake-session", tmp, states=("suppressed",),
    )[0]["wake_id"] == stoppable_wake["wake_id"]
    print("✅ Stopping a Monitor suppresses unclaimed queued wake turns")

    child_task = {
        "schema_version": "1.0",
        "task_id": "bchildwake01",
        "type": "monitor",
        "status": "completed",
        "session_id": "child-wake-session",
        "project_root": tmp,
        "owner_agent_id": "child-worker",
        "parent_session_id": "parent-wake-session",
        "parent_session_chain": ["parent-wake-session"],
        "completion_event_id": "bchildwake01:completion:2",
        "completion_sequence": 2,
        "completion_acknowledged": False,
        "completion_suppressed": False,
    }
    child_output_event = {
        "event_id": "bchildwake01:output:1",
        "type": "monitor_output",
        "session_id": "child-wake-session",
        "task_id": "bchildwake01",
        "owner_agent_id": "child-worker",
        "sequence": 1,
        "message": "child event",
        "untrusted": True,
    }
    store.save_process_task("child-wake-session", tmp, child_task)
    store.append_process_event(
        "child-wake-session", tmp, "bchildwake01", child_output_event,
    )
    parent_events = [
        {
            **child_output_event,
            "origin_session_id": "child-wake-session",
            "origin_agent_id": "child-worker",
            "session_id": "parent-wake-session",
            "owner_agent_id": None,
        },
        {
            "event_id": child_task["completion_event_id"],
            "type": "process_completed",
            "session_id": "parent-wake-session",
            "task_id": "bchildwake01",
            "owner_agent_id": None,
            "origin_session_id": "child-wake-session",
            "origin_agent_id": "child-worker",
            "sequence": 2,
            "status": "completed",
        },
    ]
    parent_wake = store.persist_process_wake(
        "parent-wake-session", tmp, None, parent_events,
        lambda fresh: "parent handled " + ", ".join(
            event["event_id"] for event in fresh
        ),
    )
    assert parent_wake is not None
    assert store.get_process_task(
        "child-wake-session", tmp, "bchildwake01",
    )["completion_acknowledged"]
    assert not store.list_pending_process_events("child-wake-session", tmp)
    assert store.get_process_wake_cursor(
        "parent-wake-session", tmp, "bchildwake01",
    ) == 2
    print("✅ Parent wake receipts atomically acknowledge child-session sources")

    unclaimed_event = {
        "event_id": "unclaimed-child:output:1",
        "type": "monitor_output",
        "session_id": "unclaimed-child-session",
        "task_id": "unclaimed-child",
        "owner_agent_id": "unclaimed-agent",
        "sequence": 1,
        "message": "park this event",
    }
    store.append_process_event(
        "unclaimed-child-session", tmp, "unclaimed-child", unclaimed_event,
    )
    unclaimed_wake = store.persist_unclaimed_process_wake(
        "unclaimed-child-session", tmp, "unclaimed-agent", unclaimed_event,
    )
    assert unclaimed_wake["state"] == "unclaimed"
    assert not store.list_pending_process_events("unclaimed-child-session", tmp)
    assert not store.claim_process_wake(unclaimed_wake["wake_id"])
    assert store.list_process_wake_turns(
        "unclaimed-child-session", tmp, states=("unclaimed",),
    )[0]["prompt"].startswith("[Unclaimed process event.")
    print("✅ Unroutable child events are parked without waking an agent")

    store.save_process_task(sid, tmp, {
        "schema_version": "1.0",
        "task_id": "monitor-task",
        "type": "monitor",
        "status": "completed",
        "output_file": os.path.join(tmp, "monitor.log"),
    })
    store.append_process_event(sid, tmp, "monitor-task", monitor_event)
    store.delete_process_task(sid, tmp, "monitor-task")
    assert not store.list_pending_process_events(sid, tmp)
    print("✅ Forgetting a process task also clears its pending monitor events")

    assert store.get_task_run("run-1", os.path.join(tmp, "other-project")) is None
    assert store.get_task_run("run-1", tmp, "other-session") is None
    assert store.get_task_run("unknown-run", tmp) is None
    request_hash = hashlib.sha256(b"stable task request").hexdigest()
    assert store.claim_task_idempotency(
        sid, tmp, "request-1", request_hash, "idempotent-run-1",
    ) is None
    store.save_task_run(sid, "idempotent-run-1", tmp, {
        "schema_version": "1.0",
        "run_id": "idempotent-run-1",
        "status": "completed",
    })
    assert store.claim_task_idempotency(
        sid, tmp, "request-1", request_hash, "idempotent-run-2",
    ) == "idempotent-run-1"
    try:
        store.claim_task_idempotency(
            sid, tmp, "request-1", hashlib.sha256(b"different request").hexdigest(),
            "idempotent-run-3",
        )
        raise AssertionError("an idempotency key cannot identify different requests")
    except ValueError as error:
        assert "different request" in str(error)
    store.release_task_idempotency(sid, tmp, "request-1", "idempotent-run-1")
    assert store.claim_task_idempotency(
        sid, tmp, "request-1", request_hash, "idempotent-run-4",
    ) == "idempotent-run-1"
    assert store.claim_task_idempotency(
        sid, tmp, "orphan-request", request_hash, "orphan-run-1",
    ) is None
    store.release_task_idempotency(sid, tmp, "orphan-request", "orphan-run-1")
    assert store.claim_task_idempotency(
        sid, tmp, "orphan-request", request_hash, "orphan-run-2",
    ) is None
    store.save_task_run(sid, "run-progress", tmp, {
        "schema_version": "1.0",
        "run_id": "run-progress",
        "run_status": "running",
        "task_specs": {"worker-b": {"schema_version": "1.0"}},
        "progress": {},
    })
    for event_id, status in (("event-start", "started"), ("event-finish", "succeeded")):
        store.append_task_event(sid, "run-progress", {
            "schema_version": "1.0",
            "type": "task_lifecycle",
            "event_id": event_id,
            "run_id": "run-progress",
            "attempt_id": "attempt-b",
            "task_id": "worker-b",
            "status": status,
            "needs": [],
            "occurred_at": 124.0,
        })
    progress_run = store.get_task_run("run-progress", tmp, sid)
    assert progress_run["run_status"] == "finalizing"
    assert progress_run["progress"]["worker-b"]["status"] == "succeeded"
    store.save_task_run(sid, "run-cancelling", tmp, {
        "schema_version": "1.0",
        "run_id": "run-cancelling",
        "run_status": "cancelling",
        "task_specs": {
            "worker-e": {"schema_version": "1.0"},
            "worker-f": {"schema_version": "1.0"},
        },
        "progress": {},
    })
    store.append_task_event(sid, "run-cancelling", {
        "schema_version": "1.0",
        "type": "task_lifecycle",
        "event_id": "event-cancelling-worker-finish",
        "run_id": "run-cancelling",
        "attempt_id": "attempt-e",
        "task_id": "worker-e",
        "status": "failed",
        "needs": [],
        "occurred_at": 124.5,
    })
    assert store.get_task_run("run-cancelling", tmp, sid)["run_status"] == "cancelling"
    store.save_task_run(sid, "run-escalation", tmp, {
        "schema_version": "1.0",
        "run_id": "run-escalation",
        "run_status": "running",
        "task_specs": {"worker-d": {"schema_version": "1.0"}},
        "progress": {},
    })
    store.append_task_event(sid, "run-escalation", {
        "schema_version": "1.0",
        "type": "task_lifecycle",
        "event_id": "event-escalation-start",
        "run_id": "run-escalation",
        "attempt_id": "attempt-d",
        "task_id": "worker-d",
        "status": "started",
        "needs": [],
        "occurred_at": 124.0,
    })
    store.append_task_event(sid, "run-escalation", {
        "schema_version": "1.0",
        "type": "task_lifecycle",
        "event_id": "event-escalation-request",
        "run_id": "run-escalation",
        "attempt_id": "attempt-d",
        "task_id": "worker-d",
        "status": "needs_escalation",
        "needs": [],
        "occurred_at": 125.0,
    })
    assert store.get_task_run("run-escalation", tmp, sid)["run_status"] == "finalizing"
    store.save_task_run(sid, "run-interrupted", tmp, {
        "schema_version": "1.0",
        "run_id": "run-interrupted",
        "run_status": "running",
        "task_specs": {"worker-c": {"schema_version": "1.0"}},
        "progress": {},
    })
    store.append_task_event(sid, "run-interrupted", {
        "schema_version": "1.0",
        "type": "task_lifecycle",
        "event_id": "event-interrupted-start",
        "run_id": "run-interrupted",
        "attempt_id": "attempt-c",
        "task_id": "worker-c",
        "status": "started",
        "needs": [],
        "occurred_at": 125.0,
    })
    store.close()
    store = Store(db)
    interrupted_run = store.get_task_run("run-interrupted", tmp, sid)
    assert interrupted_run["run_status"] == "running"
    assert interrupted_run["progress"]["worker-c"]["status"] == "started"
    assert store.get_task_events(sid, "unknown-run") == []
    try:
        store.append_task_event(sid, "run-1", {
            "type": "task_lifecycle", "status": "started",
        })
        raise AssertionError("incomplete Task events should be rejected")
    except ValueError:
        pass
    print("✅ Task lifecycle events persist by run without transcript content")

    # ── 8b. Content-addressed artifacts persist and deduplicate ──
    source_path = os.path.join(tmp, "artifact.bin")
    Path(source_path).write_bytes(b"artifact payload")
    artifact_one = store.put_artifact(source_path)
    artifact_two = store.put_artifact(source_path)
    assert artifact_one == artifact_two
    stored_path = store.get_artifact_path(artifact_one["storage_key"])
    assert stored_path is not None
    assert Path(stored_path).read_bytes() == b"artifact payload"
    store.close()
    store = Store(db)
    assert store.get_artifact_path(artifact_one["storage_key"]) == stored_path
    assert store.get_artifact_path("../outside") is None
    Path(stored_path).write_bytes(b"corrupted artifact")
    assert store.get_artifact_path(artifact_one["storage_key"]) is None
    print("✅ Content-addressed artifacts persist and deduplicate")

    # ── 9. get_view assembles plan + summary + tail ──
    view = store.get_view(sid, fresh_tail=10)
    assert view[0]["type"] == "system_plan"
    assert view[1]["type"] == "system_summary"
    assert view[1]["summary_id"] == s2  # highest-depth root
    assert view[2]["type"] == "message"
    assert len(view) == 2 + 3  # plan + summary + 3 messages
    assert "Current Plan" in view[0]["content"]
    assert "Test the store" in view[0]["content"]
    print("✅ get_view assembly OK")

    # ── 10. Fresh tail cap ──
    view_small = store.get_view(sid, fresh_tail=2)
    msgs = [v for v in view_small if v["type"] == "message"]
    assert len(msgs) == 2
    print("✅ Fresh tail cap OK")

    # ── 11. FTS5 search ──
    hits = store.search("hello", sid)
    assert len(hits) == 1
    assert hits[0]["content"] == "hello world"
    # multi-term
    hits2 = store.search("how", sid)
    assert len(hits2) == 1
    print("✅ FTS5 search OK")

    # ── 12. Active view keeps complete recent rounds within budget ──
    store.append_message(sid, "user", "first followup")
    store.append_message(
        sid, "assistant", "", tool_calls=[
            {"id": "read-1", "name": "Read", "input": {"file_path": "a.py"}},
        ],
    )
    store.append_message(sid, "tool", "older tool output " * 100, tool_use_id="read-1")
    store.append_message(sid, "user", "latest question")
    store.append_message(sid, "assistant", "latest answer")

    active = store.get_active_view_messages(sid, budget_tokens=1_000)
    assert active[0].subtype == "compact_boundary"
    assert active[1].is_compact_summary is True
    assert any(
        getattr(message, "tool_use_id", None) == "read-1" for message in active
    )
    assert any(
        getattr(message, "id", None) == "read-1"
        for item in active if getattr(item, "type", None) == "assistant"
        for message in item.tool_calls
    )

    bounded = store.get_active_view_messages(sid, budget_tokens=60)
    assert any(getattr(message, "content", None) == "latest question" for message in bounded)
    assert not any(
        "older tool output" in getattr(message, "content", "")
        for message in bounded
    )
    print("✅ Budgeted active view preserves recent tool rounds OK")

    # ── 13. Append-only invariant: no destructive methods exist ──
    assert not hasattr(store, "update_message")
    assert not hasattr(store, "delete_message")
    assert not hasattr(store, "clear_messages")
    assert not hasattr(store, "truncate")
    print("✅ Append-only invariant OK")

    # ── 14. Summary must have at least one source ──
    try:
        store.append_summary(sid, 0, "orphan", source_msg_ids=None,
                              source_summary_ids=None)
        raise AssertionError("should have raised")
    except ValueError:
        pass
    print("✅ Orphan summary rejected OK")

    orphan_source = os.path.join(tmp, "orphan.bin")
    Path(orphan_source).write_bytes(b"orphan artifact")
    orphan_artifact = store.put_artifact(orphan_source)
    store.append_message(
        sid,
        "assistant",
        f"Referenced artifact {artifact_one['storage_key']}",
    )
    preview = store.collect_unreferenced_artifacts()
    assert preview["dry_run"] is True
    assert orphan_artifact["storage_key"] in preview["candidates"]
    assert artifact_one["storage_key"] not in preview["candidates"]
    assert store.get_artifact_path(orphan_artifact["storage_key"]) is not None
    removed = store.collect_unreferenced_artifacts(dry_run=False)
    assert orphan_artifact["storage_key"] in removed["deleted"]
    assert store.get_artifact_path(orphan_artifact["storage_key"]) is None
    assert store.get_artifact_path(artifact_one["storage_key"]) is None
    print("✅ Artifact collection is dry-run by default and preserves referenced blobs")

    workflow_definition = {
        "schema_version": "1.0",
        "id": "read-package-context",
        "version": 1,
        "description": "Read a declared group of project files",
        "steps": [],
    }
    store.save_workflow_definition(tmp, sid, workflow_definition)
    workflow_list = store.list_workflow_definitions(tmp, sid)
    assert len(workflow_list) == 1
    assert workflow_list[0]["successful_runs"] == 0
    assert workflow_list[0]["successful_query_runs"] == 0
    assert store.list_workflow_definitions(tmp, "other-session") == []
    assert store.get_workflow_definition(
        tmp, "read-package-context", 1, "other-session",
    ) is None
    try:
        store.promote_workflow_definition(
            tmp, "read-package-context", 1, sid,
        )
        raise AssertionError("workflow promotion should require successful uses")
    except ValueError as error:
        assert "requires 3 successful runs across 2 query runs" in str(error)
    store.record_workflow_run(
        tmp, "read-package-context", 1, sid, "query-a", True,
    )
    store.record_workflow_run(
        tmp, "read-package-context", 1, sid, "query-a", True,
    )
    store.record_workflow_run(
        tmp, "read-package-context", 1, sid, "query-b", True,
    )
    workflow_usage = store.list_workflow_definitions(tmp, sid)[0]
    assert workflow_usage["successful_runs"] == 3
    assert workflow_usage["successful_query_runs"] == 2
    promoted_usage = store.promote_workflow_definition(
        tmp, "read-package-context", 1, sid,
    )
    assert promoted_usage == {"successful_runs": 3, "query_runs": 2}
    assert len(store.list_workflow_definitions(tmp, "other-session")) == 1
    print("✅ Workflow quarantine, use evidence, and promotion gates")

    store.close()
    print("\n🎉 All store.py tests passed")


main()