"""Local wire tests for modern MCP Tasks and legacy synchronous calls."""
import asyncio
import json
import os
import re
import sys
import tempfile
from types import SimpleNamespace

import mcp_runtime
from execute import execute_tool
from registry import register, unregister
from state import AppState, FileStateCache, ToolPermissionContext
from store import Store
from tool import ToolUseContext
from background_tasks import get_background_task_manager


def _context(root: str) -> ToolUseContext:
    state = AppState(
        messages=[],
        tool_permission_context=ToolPermissionContext(mode="bypassPermissions"),
        read_file_cache=FileStateCache(),
    )
    context = ToolUseContext(
        get_app_state=lambda: state,
        set_app_state=lambda _update: None,
        read_file_state=state.read_file_cache,
        project_root=root,
    )
    context.session_id = "modern-mcp-wire-test"
    context.query_tracking = {"chainId": "modern-mcp-wire-turn"}
    context.active_mcp_tool_names = set()
    context.active_mcp_descriptor_hashes = {}
    return context


async def _main() -> None:
    fixture_path = os.path.join(os.path.dirname(__file__), "mcp_modern_fixture_server.py")
    with tempfile.TemporaryDirectory(prefix="schema-manager-modern-mcp-") as root:
        config_path = os.path.join(root, "mcp.json")
        with open(config_path, "w", encoding="utf-8") as target:
            json.dump({"servers": {
                "modern-fixture": {
                    "transport": "stdio",
                    "protocol_generation": "modern",
                    "command": sys.executable,
                    "args": [fixture_path],
                    "oauth": False,
                    "description": "Local modern protocol fixture.",
                },
                "legacy-fixture": {
                    "transport": "stdio",
                    "protocol_generation": "legacy",
                    "command": sys.executable,
                    "args": [fixture_path],
                    "oauth": False,
                    "description": "Same fixture through legacy initialization.",
                },
                "modern-no-catalog": {
                    "transport": "stdio",
                    "protocol_generation": "modern",
                    "command": sys.executable,
                    "args": [fixture_path, "--without-catalog"],
                    "oauth": False,
                    "description": "Modern fixture without resource or prompt capabilities.",
                },
                "legacy-no-catalog": {
                    "transport": "stdio",
                    "protocol_generation": "legacy",
                    "command": sys.executable,
                    "args": [fixture_path, "--without-catalog"],
                    "oauth": False,
                    "description": "Legacy fixture without resource or prompt capabilities.",
                },
            }}, target)
        manager = mcp_runtime.MCPManager(config_path)
        context = _context(root)
        context.mcp_manager = manager
        context._store = Store(os.path.join(root, "agent-store.db"))
        try:
            await manager.connect(["modern-fixture"])
            connection = manager._connections["modern-fixture"]
            assert connection.protocol_generation.startswith("modern:")
            assert "2026-07-28" in connection.supported_versions
            assert connection.tasks_extension_supported
            assert connection.subscriptions_active, connection.subscription_error_type
            valid_header_schema = {
                "type": "object",
                "properties": {
                    "tenant": {"type": "string", "x-mcp-header": "Tenant"},
                },
            }
            mcp_runtime.MCPManager._validate_tool_schema(
                valid_header_schema, modern=True,
            )
            invalid_header_schemas = [
                {
                    "type": "object",
                    "properties": {
                        "tenant": {"type": "string", "x-mcp-header": "Bad Header"},
                    },
                },
                {
                    "type": "object",
                    "properties": {
                        "tenant": {"type": "array", "x-mcp-header": "Tenant"},
                    },
                },
                {
                    "type": "object",
                    "properties": {"tenant": {"type": "string"}},
                    "allOf": [{"properties": {
                        "tenant": {"type": "string", "x-mcp-header": "Tenant"},
                    }}],
                },
            ]
            for invalid_schema in invalid_header_schemas:
                try:
                    mcp_runtime.MCPManager._validate_tool_schema(
                        invalid_schema, modern=True,
                    )
                    raise AssertionError("invalid modern x-mcp-header schema was accepted")
                except ValueError as error:
                    assert "x-mcp-header" in str(error)
            names = await manager.refresh_server_tools("modern-fixture")
            tool_name = next(name for name in names if name.endswith("__greet"))
            await manager.search_and_activate(f"select:{tool_name}", context)
            context.active_mcp_tool_names.add(tool_name)
            context.active_mcp_descriptor_hashes[tool_name] = manager._tools[
                tool_name
            ].mcp_info["descriptorHash"]
            response = await execute_tool({
                "id": "modern-wire-call",
                "name": tool_name,
                "input": {"name": "Ada"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not response.is_error, response
            assert "Hello, Ada." in response.result_message.content
            remote_connection = manager._connections["modern-fixture"]
            assert remote_connection.tasks_extension_supported, (
                remote_connection.negotiated_capabilities
            )
            task_tool_name = next(
                name for name in remote_connection.tool_names
                if name.endswith("__delayed_echo")
            )
            assert "taskSupport" not in manager._tools[task_tool_name].mcp_info
            await manager.search_and_activate(f"select:{task_tool_name}", context)
            task_response = await execute_tool({
                "id": "modern-background-task",
                "name": task_tool_name,
                "input": {"value": "durable"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not task_response.is_error, task_response
            task_id_match = re.search(r"MCP task `([^`]+)`", task_response.result_message.content)
            assert task_id_match, task_response.result_message.content
            task_manager = get_background_task_manager(context)
            completed_task = await task_manager.wait(task_id_match.group(1))
            assert completed_task["status"] == "completed", completed_task
            with open(completed_task["output_file"], encoding="utf-8") as task_output:
                task_text = task_output.read()
            assert "Echo: durable" in task_text, task_text
            print("✅ Modern MCP Tasks persist, poll, and fetch through the process-handle manager")

            cancel_response = await execute_tool({
                "id": "modern-cancel-task",
                "name": task_tool_name,
                "input": {"value": "cancel"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not cancel_response.is_error, cancel_response
            cancel_match = re.search(r"MCP task `([^`]+)`", cancel_response.result_message.content)
            assert cancel_match
            cancel_record = await task_manager.stop(cancel_match.group(1))
            assert cancel_record["status"] in {"cancelled", "cancel_requested", "cancelling"}, cancel_record
            print("✅ Modern Tasks cancellation is sent through tasks/cancel")

            add_tool_name = next(
                name for name in remote_connection.tool_names
                if name.endswith("__add_farewell_tool")
            )
            await manager.search_and_activate(f"select:{add_tool_name}", context)
            revision_before_event = remote_connection.catalog_revision
            remote_connection.catalog_refresh_completed.clear()
            add_tool_response = await execute_tool({
                "id": "modern-add-tool",
                "name": add_tool_name,
                "input": {"name": "Ada"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not add_tool_response.is_error, add_tool_response
            await asyncio.wait_for(
                remote_connection.catalog_refresh_completed.wait(), timeout=3,
            )
            assert remote_connection.catalog_revision == revision_before_event + 1
            farewell_name = next(
                name for name in remote_connection.tool_names
                if name.endswith("__farewell")
            )
            refreshed_selection = await manager.search_and_activate(
                f"select:{farewell_name}", context,
            )
            assert farewell_name in refreshed_selection
            print("✅ Subscriptions/listen forwards tool changes into atomic catalog refresh")
            modern_resources = await manager.list_resources("modern-fixture", limit=10)
            assert any(item["uri"] == "docs://guide/start" for item in modern_resources)
            modern_resource = await manager.read_resource(
                "modern-fixture", "docs://guide/start",
            )
            assert modern_resource["contents"][0]["text"] == "Modern resource content."
            modern_prompts = await manager.list_prompts("modern-fixture", limit=10)
            assert any(item["name"] == "summarize_document" for item in modern_prompts)
            modern_prompt = await manager.get_prompt(
                "modern-fixture", "summarize_document", {"document": "a report"},
            )
            assert "Summarize: a report" in json.dumps(modern_prompt)
            print("✅ Modern resources and prompts use bounded manager adapters")

            original_call_tool = remote_connection.call_tool
            calls_for_input = []

            async def require_input(
                name,
                arguments,
                input_responses=None,
                request_state=None,
                elicitation_handler=None,
            ):
                calls_for_input.append({
                    "name": name,
                    "arguments": arguments,
                    "input_responses": input_responses,
                    "request_state": request_state,
                    "elicitation_handler": elicitation_handler,
                })
                if input_responses is not None:
                    assert request_state == "opaque-state"
                    assert input_responses["consent"].action == "accept"
                    return SimpleNamespace(
                        result_type="complete",
                        content=[SimpleNamespace(text="Consent recorded.")],
                        is_error=False,
                    )
                return type("InputRequired", (), {
                    "resultType": "input_required",
                    "inputRequests": {"consent": SimpleNamespace(
                        mode="form",
                        message="Approve this action?",
                        requested_schema={
                            "type": "object",
                            "properties": {"approved": {"type": "boolean"}},
                            "required": ["approved"],
                        },
                    )},
                    "requestState": "opaque-state",
                })()

            async def host_elicitation(request, metadata):
                assert request.message == "Approve this action?"
                assert metadata == {
                    "server_name": "modern-fixture",
                    "tool_name": tool_name,
                }
                return mcp_runtime.mcp_types.ElicitResult(
                    action="accept", content={"approved": True},
                )

            context.handle_elicitation = host_elicitation
            remote_connection.call_tool = require_input
            input_required = await execute_tool({
                "id": "modern-input-required",
                "name": tool_name,
                "input": {"name": "Ada"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            remote_connection.call_tool = original_call_tool
            assert not input_required.is_error
            assert "Consent recorded." in input_required.result_message.content
            assert len(calls_for_input) == 2
            assert all(call["name"] == "greet" for call in calls_for_input)
            assert all(call["arguments"] == {"name": "Ada"} for call in calls_for_input)
            assert calls_for_input[0]["input_responses"] is None
            assert calls_for_input[1]["request_state"] == "opaque-state"
            assert calls_for_input[1]["input_responses"]["consent"].content == {
                "approved": True,
            }
            print("✅ MCP 2 stateless discovery and stdio tool call pass through the direct runtime")
            print("✅ MCP input-required responses continue with opaque request state")

            calls_for_unknown = []

            async def unknown_result(name, arguments, **_kwargs):
                calls_for_unknown.append((name, arguments))
                return SimpleNamespace(result_type="unsupported-result")

            remote_connection.call_tool = unknown_result
            unknown_response = await execute_tool({
                "id": "modern-unknown-result",
                "name": tool_name,
                "input": {"name": "Ada"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            remote_connection.call_tool = original_call_tool
            assert unknown_response.is_error
            assert '"status":"unknown_result_type"' in unknown_response.result_message.content
            assert calls_for_unknown == [("greet", {"name": "Ada"})]
            print("✅ Unknown MCP result types fail closed without replay")

            await manager.connect(["legacy-fixture"])
            legacy_connection = manager._connections["legacy-fixture"]
            assert legacy_connection.protocol_generation == "legacy-initialize-session-v1"
            assert not legacy_connection.tasks_extension_supported
            legacy_resources = await manager.list_resources("legacy-fixture", limit=10)
            assert any(item["uri"] == "docs://guide/start" for item in legacy_resources)
            legacy_prompts = await manager.list_prompts("legacy-fixture", limit=10)
            assert any(item["name"] == "summarize_document" for item in legacy_prompts)
            legacy_names = await manager.refresh_server_tools("legacy-fixture")
            legacy_task_name = next(name for name in legacy_names if name.endswith("__delayed_echo"))
            await manager.search_and_activate(f"select:{legacy_task_name}", context)
            remote_handle_count = sum(
                task["type"] == "remote_mcp" for task in task_manager.list_tasks()
            )
            legacy_result = await execute_tool({
                "id": "legacy-task-declined",
                "name": legacy_task_name,
                "input": {"value": "synchronous"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not legacy_result.is_error
            assert "Echo: synchronous" in legacy_result.result_message.content
            assert sum(
                task["type"] == "remote_mcp" for task in task_manager.list_tasks()
            ) == remote_handle_count
            print("✅ Legacy connection executes task-decorated tools synchronously without a handle")
            print("✅ Legacy resources and prompts use MCP 2 pagination params")

            from mcp_tools import ListMcpResourcesTool
            register(ListMcpResourcesTool)
            try:
                for server_name in ("modern-no-catalog", "legacy-no-catalog"):
                    await manager.connect([server_name])
                    assert not manager._connections[server_name].resources_available
                    unsupported = await execute_tool({
                        "id": f"{server_name}-unsupported-resources",
                        "name": "ListMcpResources",
                        "input": {"server": server_name},
                    }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
                    unsupported_payload = json.loads(unsupported.result_message.content)
                    assert unsupported_payload["status"] == "unsupported_capability", unsupported_payload
                    assert "does not advertise resources" in unsupported_payload["message"]
            finally:
                unregister("ListMcpResources")
            print("✅ Both protocol generations return unsupported_capability without resources")

            from mcp import ClientSession, StdioServerParameters
            from mcp.client.stdio import stdio_client

            async with stdio_client(StdioServerParameters(
                command=sys.executable,
                args=[fixture_path],
            )) as (read_stream, write_stream):
                async with ClientSession(read_stream, write_stream) as client:
                    discovery = await client.discover()
                    client.adopt(discovery)
                    no_extension_result = await client.call_tool(
                        "delayed_echo", {"value": "no-extension"},
                    )
            assert "Echo: no-extension" in json.dumps(no_extension_result.model_dump(
                mode="json", by_alias=True, exclude_none=True,
            ))
            print("✅ Modern call without Tasks opt-in stays synchronous")
        finally:
            await manager.close()
            context._store.close()


if __name__ == "__main__":
    asyncio.run(_main())