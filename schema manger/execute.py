"""
execute.py — the uniform tool execution pipeline.

Equivalent of src/services/tools/toolExecution.ts (the single-tool path
inside checkPermissionsAndCallTool). Order matches the source:

  find tool → abort check → schema parse → validate_input → backfill
  observable input → permission gauntlet → tool.call → persist large
  result → map to wire block → build ToolResultMessage

Two-audience error split:
  - validate_input fails → error content goes to the MODEL (retryable)
  - permission denied    → error content goes to the MODEL (with workaround)

Deferred (TODO, hooks not built): PreToolUse / PostToolUse / Failure hooks,
resolveHookPermissionDecision, and progress message streaming (needs the
execute_tool_streaming generator — next refactor).
"""
from __future__ import annotations

import json
import hashlib
import logging
import os
import tempfile
from difflib import get_close_matches
from dataclasses import dataclass
from typing import Any

from messages import ToolResultMessage, create_user_message
from permission_types import PermissionAskDecision, PermissionDecision
from permissions import has_permissions_to_use_tool
from registry import find
from tool import (
    Tool, ToolResult, ToolUseContext, ValidationResult, current_tool_use_id,
)

from loop_guard import LoopGuardState, check_loop


logger = logging.getLogger(__name__)


def _guard_state(ctx) -> LoopGuardState:
    if not hasattr(ctx, "_loop_guard"):
        ctx._loop_guard = LoopGuardState()
    return ctx._loop_guard

# Exact strings from src/utils/messages.ts
CANCEL_MESSAGE = (
    "The user doesn't want to take this action right now. STOP what you are "
    "doing and wait for the user to tell you how to proceed."
)

DENIAL_WORKAROUND_GUIDANCE = (
    "IMPORTANT: You *may* attempt to accomplish this action using other tools "
    "that might naturally be used to accomplish this goal. But you *should not* "
    "attempt to work around this denial in malicious ways. You should only try "
    "to work around this restriction in reasonable ways that do not attempt to "
    "bypass the intent behind this denial. If you believe this capability is "
    "essential to complete the user's request, STOP and explain to the user "
    "what you were trying to do and why you need this permission. Let the user "
    "decide how to proceed."
)


# ── Result type ──────────────────────────────────────────────────────────

@dataclass
class ExecutionResult:
    """What execute_tool() returns to the orchestration layer."""
    tool_use_id: str
    tool_name: str
    result_message: ToolResultMessage
    result_block: dict
    is_error: bool
    context_modifier: Any = None


def _mcp_call_fingerprint(tool_name: str, raw_input: Any) -> str:
    payload = json.dumps(
        [tool_name, raw_input],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _parent_has_tool_search(parent_message: Any) -> bool:
    for call in getattr(parent_message, "tool_calls", None) or []:
        name = call.get("name") if isinstance(call, dict) else getattr(call, "name", None)
        if name == "ToolSearch":
            return True
    return False


def _mcp_server_disconnected(context: ToolUseContext, tool: Tool) -> bool:
    manager = getattr(context, "mcp_manager", None)
    server_name = (getattr(tool, "mcp_info", None) or {}).get("serverName")
    connections = getattr(manager, "_connections", None)
    if not isinstance(connections, dict) or not isinstance(server_name, str):
        return False
    connection = connections.get(server_name)
    if connection is None:
        return True
    worker = getattr(connection, "worker_task", None)
    return worker is None or worker.done()


def _mcp_round_token(context: ToolUseContext, tool_use_id: str) -> Any:
    token = getattr(context, "_mcp_activation_step_id", None)
    if token is not None:
        return token
    tracking = getattr(context, "query_tracking", None)
    if isinstance(tracking, dict):
        return (tracking.get("chainId"), tracking.get("depth"))
    return tool_use_id


# ── The pipeline ─────────────────────────────────────────────────────────

async def execute_tool(
    tool_use: dict,
    context: ToolUseContext,
    can_use_tool: Any = None,
    parent_message: Any = None,
    on_progress: Any = None,
) -> ExecutionResult:
    """Execute ONE tool call through the full pipeline."""
    tool_use_id = tool_use.get("id", "")
    tool_name = tool_use.get("name", "")
    raw_input = tool_use.get("input", {})

    # ── 1. Find tool ──
    tool = find(tool_name)
    if tool is None:
        if tool_name.startswith("mcp__"):
            from registry import all_tools

            mcp_names = [
                candidate.name for candidate in all_tools()
                if candidate.name.startswith("mcp__")
            ]
            suggestions = get_close_matches(tool_name, mcp_names, n=1, cutoff=0.72)
            if suggestions:
                return _error_result(
                    tool_use_id,
                    tool_name,
                    f"Unknown MCP tool {tool_name!r}. Did you mean "
                    f"`{suggestions[0]}`? Use ToolSearch with "
                    f"`select:{suggestions[0]}` to activate its exact schema.",
                )
        return _error_result(
            tool_use_id, tool_name,
            f"Unknown tool: {tool_name}. Available tools: {_list_tool_names()}",
        )

    try:
        enabled = bool(tool.is_enabled())
    except Exception:
        enabled = False
    if not enabled:
        return _error_result(
            tool_use_id, tool_name,
            f"Tool {tool_name} is disabled by runtime policy.",
        )

    allowed_tools = getattr(context, "allowed_tool_names", None)
    if allowed_tools is not None and tool_name not in allowed_tools:
        return _error_result(
            tool_use_id, tool_name,
            f"Tool {tool_name} is not available in this task context.",
        )
    active_mcp_hashes = getattr(context, "active_mcp_descriptor_hashes", None)
    descriptor_hash = (getattr(tool, "mcp_info", None) or {}).get("descriptorHash")
    active_mcp_names = getattr(context, "active_mcp_tool_names", set())
    is_active = tool_name in active_mcp_names
    hash_matches = (
        not isinstance(active_mcp_hashes, dict)
        or active_mcp_hashes.get(tool_name) == descriptor_hash
    )
    step_start_names = getattr(
        context, "_mcp_active_at_step_start", active_mcp_names,
    )
    activated_this_step = (
        getattr(tool, "is_mcp", False)
        and is_active
        and hash_matches
        and tool_name not in step_start_names
        and _parent_has_tool_search(parent_message)
    )
    if activated_this_step:
        recovery = {
            "status": "activated_this_step",
            "reason_code": "activated_this_step",
            "tool": tool_name,
            "instruction": (
                "ToolSearch activated this schema during the current model response. "
                "The schema was not available when that response was generated; "
                "call the tool in the next model step. This attempt did not contact the server."
            ),
        }
        return _error_result(
            tool_use_id, tool_name,
            json.dumps(recovery, ensure_ascii=True, separators=(",", ":")),
        )

    needs_mcp_activation = (
        getattr(tool, "is_mcp", False)
        and (
            not is_active or not hash_matches
        )
    )
    if (
        needs_mcp_activation
        and _parent_has_tool_search(parent_message)
    ):
        pending = {
            "status": "activation_pending_same_response",
            "reason_code": "same_response_tool_search",
            "tool": tool_name,
            "instruction": (
                "ToolSearch is part of this model response, but this call cannot use "
                "schemas activated within the same response. Check the ToolSearch "
                "result and call this tool in the next model step if activated. "
                "This attempt did not contact the MCP server and does not count toward "
                "the activation retry limit."
            ),
        }
        return _error_result(
            tool_use_id, tool_name,
            json.dumps(pending, ensure_ascii=True, separators=(",", ":")),
        )

    if needs_mcp_activation:
        if is_active and not hash_matches:
            reason_code = "hash_changed"
        else:
            inactive_reasons = getattr(context, "mcp_activation_reasons", {})
            reason_code = (
                inactive_reasons.get(tool_name)
                if isinstance(inactive_reasons, dict)
                else None
            ) or ("server_disconnected" if _mcp_server_disconnected(context, tool) else "not_activated")

        schema = getattr(tool, "input_json_schema", None)
        schema_json = json.dumps(schema, ensure_ascii=True) if isinstance(schema, dict) else "{}"
        failures = getattr(context, "mcp_activation_failures", None)
        if not isinstance(failures, dict):
            failures = {}
            context.mcp_activation_failures = failures
        fingerprint = _mcp_call_fingerprint(tool_name, raw_input)
        round_token = _mcp_round_token(context, tool_use_id)
        previous = failures.get(fingerprint, {})
        count = int(previous.get("count", 0))
        if previous.get("round") != round_token:
            count += 1
        failures[fingerprint] = {"count": count, "round": round_token}
        if len(failures) > 256:
            oldest = next(iter(failures))
            if oldest != fingerprint:
                failures.pop(oldest, None)

        if count >= 4:
            blocked = {
                "status": "activation_loop_blocked",
                "reason_code": reason_code,
                "tool": tool_name,
                "attempts": count,
                "instruction": (
                    "This identical MCP call has repeatedly failed activation. "
                    "Do not retry it. Stop and report the activation problem to the user."
                ),
            }

            def stop_query(target: ToolUseContext) -> ToolUseContext:
                target.mcp_activation_stop.update({
                    "tool": tool_name,
                    "reason_code": reason_code,
                    "attempts": count,
                })
                return target

            return _error_result(
                tool_use_id, tool_name,
                json.dumps(blocked, ensure_ascii=True, separators=(",", ":")),
                context_modifier=stop_query,
            )

        instruction = (
            f"Call ToolSearch with 'select:{tool_name}' to activate this exact schema, "
            "then retry in a later model step. This attempt did not contact the MCP server."
        )
        if count >= 2:
            instruction = (
                f"Repeated activation failure {count}/4 (reason: {reason_code}). "
                + instruction
            )
        recovery = {
            "status": "needs_activation",
            "reason_code": reason_code,
            "attempts": count,
            "tool": tool_name,
            "input_schema": schema if len(schema_json) <= 8_000 else None,
            "instruction": instruction,
        }
        return _error_result(
            tool_use_id, tool_name,
            json.dumps(recovery, ensure_ascii=True, separators=(",", ":")),
        )

    # ── 2. Abort check (before doing any work) ──
    abort = getattr(context, "abort_controller", None)
    if abort is not None and getattr(abort, "aborted", False):
        return _error_result(tool_use_id, tool_name, CANCEL_MESSAGE)
    # ── 2b. Loop guard (before execution) ──
    signal = check_loop(_guard_state(context), tool_name, raw_input)
    if signal.action == "block":
        return _error_result(tool_use_id, tool_name, signal.reason)
    loop_warning = signal.reason if signal.action == "warn" else None


    # ── 3. Schema parse ──
    try:
        parsed_input = (
            tool.input_schema(**raw_input) if raw_input else tool.input_schema()
        )
    except Exception as e:
        return _error_result(
            tool_use_id, tool_name, f"Invalid input for {tool_name}: {e}",
        )

    file_scope = getattr(context, "file_scope", None)
    if file_scope is not None and tool_name in ("Read", "Edit", "Write"):
        path_error = file_scope.check_access(
            tool_name, getattr(parsed_input, "file_path", ""),
        )
        if path_error:
            return _error_result(tool_use_id, tool_name, path_error)
    if file_scope is not None and tool_name in (
        "GetEditContext", "FindReferences", "FindImports",
    ):
        path_error = file_scope.check_access(
            "Read", getattr(parsed_input, "file_path", ""),
        )
        if path_error:
            return _error_result(tool_use_id, tool_name, path_error)
    if file_scope is not None and tool_name in (
        "Grep", "Glob", "RepoMap", "FindCallers", "FindCallees", "IndexCode",
        "FindImports", "PyrightReferences", "PyrightDefinition", "AstGrep",
    ):
        path_error = file_scope.check_search_access(
            getattr(parsed_input, "path", "."),
        )
        if path_error:
            return _error_result(tool_use_id, tool_name, path_error)

    # ── 4. validate_input (model-audience coherence check) ──
    try:
        validation: ValidationResult = tool.validate_input(parsed_input, context)
        if not validation.result:
            return _error_result(
                tool_use_id, tool_name,
                f"Validation failed: {validation.message or 'unknown'}",
                error_code=validation.error_code,
            )
    except Exception as e:
        logger.error("Tool %s validate_input raised: %s", tool_name, e)
        return _error_result(tool_use_id, tool_name, f"Validation error: {e}")

    # ── 5. backfill_observable_input (on a COPY — never mutate API input) ──
    if tool.backfill_observable_input is not None:
        try:
            observable_input = dict(raw_input)
            tool.backfill_observable_input(observable_input)
        except Exception as e:
            logger.warning("backfill_observable_input raised for %s: %s", tool_name, e)
            observable_input = raw_input
    else:
        observable_input = raw_input

    # ── 6. Permission gauntlet ──
    # TODO: PreToolUse hooks + resolveHookPermissionDecision when built.
    try:
        decision: PermissionDecision = await has_permissions_to_use_tool(
            tool, observable_input, context,
            assistant_message=parent_message,
            tool_use_id=tool_use_id,
        )
    except Exception as e:
        logger.error("Permission check for %s raised: %s", tool_name, e)
        return _error_result(tool_use_id, tool_name, f"Permission check error: {e}")

    # ── 7. Apply decision ──
    if decision.behavior == "allow":
        final_input = getattr(decision, "updated_input", None) or parsed_input.model_dump()
    elif decision.behavior == "ask":
        approved = await _ask_human(tool_name, decision, context, can_use_tool)
        if not approved:
            return _error_result(
                tool_use_id, tool_name, _build_denial_message(tool_name, decision),
            )
        final_input = getattr(decision, "updated_input", None) or parsed_input.model_dump()
    elif decision.behavior == "deny":
        return _error_result(
            tool_use_id, tool_name, _build_denial_message(tool_name, decision),
        )
    else:
        return _error_result(
            tool_use_id, tool_name,
            f"Unexpected permission behavior: {decision.behavior}",
        )

    if final_input != parsed_input.model_dump():
        try:
            parsed_input = tool.input_schema(**final_input)
        except Exception as e:
            return _error_result(
                tool_use_id, tool_name, f"Updated input invalid: {e}",
            )

    execution_store = getattr(context, "_store", None)
    execution_session = getattr(context, "session_id", None)
    execution_root = getattr(context, "project_root", None)
    journal_claimed = False
    if (
        tool_name not in {"Bash", "Monitor"}
        and tool_use_id
        and execution_store is not None
        and execution_session
        and execution_root
    ):
        try:
            is_read_only = bool(tool.is_read_only(parsed_input))
        except Exception:
            is_read_only = False
        if not is_read_only:
            request_payload = json.dumps(
                [tool_name, parsed_input.model_dump(mode="json")],
                ensure_ascii=True,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            )
            request_hash = hashlib.sha256(request_payload.encode("utf-8")).hexdigest()
            try:
                journal_state = execution_store.claim_tool_execution(
                    execution_session,
                    execution_root,
                    tool_use_id,
                    tool_name,
                    request_hash,
                )
            except Exception as error:
                return _error_result(
                    tool_use_id,
                    tool_name,
                    f"Could not claim side-effect execution safely: {type(error).__name__}.",
                )
            if journal_state != "claimed":
                return _error_result(
                    tool_use_id,
                    tool_name,
                    "This tool-call ID has a prior "
                    f"{journal_state} execution record. It was not run again; "
                    "inspect the session and affected resources before retrying.",
                )
            journal_claimed = True

    staged_path_alias: tuple[str, str] | None = None
    if (
        file_scope is not None
        and getattr(file_scope, "staging_root", None) is not None
        and tool_name in ("Read", "Edit", "Write")
    ):
        try:
            original_path = getattr(parsed_input, "file_path", "")
            staged_path = file_scope.execution_path(tool_name, original_path)
            original_canonical = file_scope.leases.resolve(original_path)
            parsed_input = parsed_input.model_copy(
                update={"file_path": staged_path},
            )
            staged_path_alias = (original_canonical, staged_path)
        except Exception as e:
            return _error_result(
                tool_use_id, tool_name, f"Could not resolve staged path: {e}",
            )

    # ── 8. Execute ──
    tool_use_token = current_tool_use_id.set(tool_use_id)
    try:
        tool_result: ToolResult = await tool.call(
            parsed_input, context, can_use_tool, parent_message, on_progress,
        )
    except Exception as e:
        if journal_claimed:
            execution_store.finish_tool_execution(
                execution_session, execution_root, tool_use_id, "uncertain",
            )
        logger.error("Tool %s call() raised: %s", tool_name, e)
        error_message = str(e)
        if file_scope is not None and getattr(file_scope, "staging_root", None):
            error_message = error_message.replace(
                file_scope.staging_root + os.sep,
                file_scope.project_root + os.sep,
            )
        return _error_result(
            tool_use_id, tool_name, f"Tool execution failed: {error_message}",
        )
    finally:
        current_tool_use_id.reset(tool_use_token)
    if journal_claimed:
        execution_store.finish_tool_execution(
            execution_session, execution_root, tool_use_id, "completed",
        )
    if (
        getattr(tool, "is_mcp", False)
        and isinstance(tool_result.data, dict)
        and not tool_result.data.get("is_error", False)
    ):
        failures = getattr(context, "mcp_activation_failures", None)
        if isinstance(failures, dict):
            failures.pop(_mcp_call_fingerprint(tool_name, raw_input), None)

    if staged_path_alias is not None:
        original_path, staged_path = staged_path_alias
        cache = getattr(context, "read_file_state", None)
        staged_state = cache.get(staged_path) if cache is not None else None
        if staged_state is not None:
            extras = {
                key: value for key, value in staged_state.items()
                if key not in ("content", "mtime")
            }
            cache.set(
                original_path,
                staged_state.get("content", ""),
                staged_state.get("mtime", 0),
                **extras,
            )
        tool_result.data = file_scope.externalize_result(tool_result.data)

    # ── 9. Persist large results ──
    data_for_model = await _maybe_persist_large_result(tool, tool_result.data, tool_use_id)

    # ── 10. Map to wire format ──
    try:
        block = tool.map_tool_result_to_tool_result_block_param(
            data_for_model, tool_use_id,
        )
    except Exception as e:
        logger.error("Tool %s map_tool_result raised: %s", tool_name, e)
        return _error_result(tool_use_id, tool_name, f"Result formatting failed: {e}")

    if loop_warning:
        warning = f"[Loop guard] {loop_warning}"
        content = block.get("content")
        if isinstance(content, str):
            block["content"] = f"{content}\n\n{warning}" if content else warning
        elif isinstance(content, list):
            block["content"] = [*content, {"type": "text", "text": warning}]
        else:
            block["content"] = warning

    # ── 11. Build result message ──
    result_message = ToolResultMessage(
        tool_use_id=tool_use_id,
        content=_block_content_to_str(block),
        is_error=bool(block.get("is_error", False)),
    )

    result_is_error = bool(block.get("is_error", False))

    return ExecutionResult(
        tool_use_id=tool_use_id,
        tool_name=tool_name,
        result_message=result_message,
        result_block=block,
        is_error=result_is_error,
        context_modifier=tool_result.context_modifier,
    )


# ── Helpers ─────────────────────────────────────────────────────────────

def _error_result(
    tool_use_id: str,
    tool_name: str,
    message: str,
    error_code: int = 0,
    context_modifier: Any = None,
) -> ExecutionResult:
    content = message
    if error_code:
        content = f"{message} (error_code={error_code})"
    return ExecutionResult(
        tool_use_id=tool_use_id,
        tool_name=tool_name,
        result_message=ToolResultMessage(
            tool_use_id=tool_use_id, content=content, is_error=True,
        ),
        result_block={
            "type": "tool_result",
            "tool_use_id": tool_use_id,
            "content": content,
            "is_error": True,
        },
        context_modifier=context_modifier,
        is_error=True,
    )


async def _ask_human(
    tool_name: str,
    decision: PermissionAskDecision,
    context: ToolUseContext,
    can_use_tool: Any,
) -> bool:
    """Ask for approval. can_use_tool → request_prompt → input()."""
    if can_use_tool is not None and callable(can_use_tool):
        try:
            decision.metadata = {
                **(decision.metadata or {}),
                "tool_name": tool_name,
            }
            return bool(await can_use_tool(decision))
        except Exception as e:
            logger.error("can_use_tool raised: %s", e)
            return False

    if context.request_prompt is not None:
        try:
            response = await context.request_prompt(
                "permission", f"Allow {tool_name}? {decision.message}",
            )
            if isinstance(response, dict):
                return bool(response.get("approved", False))
            return bool(response)
        except Exception as e:
            logger.error("request_prompt raised: %s", e)
            return False

    if context.should_avoid_permission_prompts:
        return False

    print(f"\n⚠️  Permission required: {tool_name}")
    print(f"   {decision.message}")
    print(f"   [y]es / [n]o: ", end="", flush=True)
    try:
        return input().strip().lower() in ("y", "yes")
    except (EOFError, KeyboardInterrupt):
        return False


def _build_denial_message(tool_name: str, decision: PermissionDecision) -> str:
    base = getattr(decision, "message", "") or (
        f"Permission to use {tool_name} has been denied."
    )
    return f"{base}\n\n{DENIAL_WORKAROUND_GUIDANCE}"


async def _maybe_persist_large_result(tool: Tool, data: Any, tool_use_id: str) -> Any:
    """If serialized data exceeds max_result_size_chars, spill to disk."""
    try:
        data_str = data if isinstance(data, str) else json.dumps(data, default=str)
    except Exception:
        return data
    if len(data_str) <= tool.max_result_size_chars:
        return data
    try:
        fd, path = tempfile.mkstemp(
            prefix=f"tool_result_{tool_use_id}_", suffix=".txt",
        )
        with os.fdopen(fd, "w") as f:
            f.write(data_str)
        preview = data_str[: tool.max_result_size_chars // 2]
        return (
            f"{preview}\n\n... [output truncated — full output at {path}] ...\n\n"
            f"Use Read tool to inspect {path} if needed."
        )
    except Exception as e:
        logger.error("Failed to persist large result: %s", e)
        return data


def _block_content_to_str(block: dict):
    content = block.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        # Image/document blocks must pass through to the model, not flatten to ""
        if any(isinstance(c, dict) and c.get("type") != "text" for c in content):
            return content
        return "\n".join(
            c.get("text", "") for c in content
            if isinstance(c, dict) and c.get("type") == "text"
        )
    return str(content) if content else ""
    

def _list_tool_names() -> str:
    from registry import all_tools
    return ", ".join(t.name for t in all_tools())