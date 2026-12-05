# Session Log: 2026-12-05

## Scope

Investigate and fix the MCP ToolSearch activation loop shown in user-provided transcripts, then address the related MCP error-reporting and discovery-output issues. No live MCP server or model-provider call was made by the agent.

## Findings

- `StreamingToolExecutor` passed a shallow context copy to `execute_tool`; ToolSearch assigned replacement activation sets to that copy, so the next model step could see no activation. Existing MCP tests activated tools directly and missed the executor path.
- `search_and_activate` itself accumulates active tools with LRU eviction; it did not replace the set on each search.
- Descriptor hashes already use sorted-key canonical JSON. The host timeout note was added after hashing, so it was a provenance/output bug, not the activation-hash cause.
- A user-shared post-fix transcript showed `create_repository` reaching `POST https://api.github.com/user/repos` and receiving `403 Resource not accessible by integration`. The MCP activation path therefore progressed to the GitHub API in that run, but GitHub rejected the operation. The screenshot does not identify the missing permission or exact credential configuration. No successful repository creation is shown; verify the repository before retrying.

## Completed

- ToolSearch now works on a private activation snapshot and returns names, order, descriptor hashes, eviction reasons, and presentation state through `ToolResult.context_modifier`. Regression coverage runs it through both `StreamingToolExecutor` and `tool_orchestration.py`, then calls the activated tool against the offline fake server.
- Same-response ToolSearch plus an MCP call is handled regardless of tool-call order. Calls whose schemas were activated in that response return `activated_this_step`; reverse-order calls return `activation_pending_same_response`. Neither reaches the server or increments the activation breaker.
- Added activation reason codes: `not_activated`, `evicted`, `hash_changed`, and `server_disconnected`. Identical tool/argument fingerprints are counted once per model step, warned at attempt two, and blocked at attempt four. The fourth failure propagates a stop modifier, emits a user-visible notice, and terminates the query. A later successful call clears its failure streak.
- Host MCP exceptions are logged locally with traceback, exception type, operation, and a generated request ID. Model-facing host errors remain sanitized. Unsupported resource/prompt capabilities return `unsupported_capability`.
- Server tool results marked `isError` remain useful, bounded, and explicitly untrusted; common credential assignments, Bearer tokens, and GitHub/OpenAI-style token strings are redacted before presentation.
- ToolSearch supports paginated `mode="list"` output with names and one-line descriptions and no schema activation. The resident directory lists all names when they fit and groups larger catalogs. A deterministic 46-tool fixture verifies grouping; the existing synthetic directory measurement remains 1,818 characters / 631 tokens and the eight-query ranking score remains top-1 8/8, Recall@5 8/8, MRR 1.000. These remain fixture measurements, not live-use quality.
- Host timeout/Tasks guidance is separate from server descriptions. Server descriptions, instructions, tool results, resource/prompt data, and Task results are bounded and delimited with a random per-session marker. Instructions are shown once per context. Textual session/connection changes reset activation and per-session presentation/breaker state.
- Updated `memory/schema-manager-overview.md` and `schema manger/MCP_AND_CODE_INTELLIGENCE.md` with current implementation and verification status.

## Verification

- Added a regression that first reproduced the activation loss through the streaming executor; after the fix, ToolSearch activation and subsequent fake-server calls pass through both executor paths.
- `test_mcp_runtime.py`, `test_query.py`, `test_tool_orchestration.py`, `test_streaming_executor.py`, `test_ui.py`, and `test_mcp_discovery_measure.py` passed during focused verification.
- Final `bash run_offline_checks.sh` passed the full offline test sweep and `pip check` (`No broken requirements found`).
- Editor diagnostics reported no errors in edited Python files; `git diff --check` was clean.
- The timeout and unsupported-capability cases intentionally exercise local exception logging; their tracebacks in test output are expected fixture logs.

## Not Yet Verified

- No live MCP server or model-provider call was made by the agent. The GitHub 403 evidence is from the user-provided screenshot, not an agent-run request.
- Real-server descriptor-hash stability across repeated list fetches remains unverified pending explicit authorization.
- GitHub repository-creation permission requirements cannot be inferred exactly from the screenshot because the connector authentication type and granted permissions are not shown.
- Prior Dec 4 follow-ups remain: targeted elicitation tests for decline, malformed schemas, MRTR round limits, and `tasks/update` failures.
- Remote MCP interoperability, modern remote OAuth step-up, and Windows process-tree behavior remain unverified.
