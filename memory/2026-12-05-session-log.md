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
- Diagnosed the `ListMcpResources` `TypeError`: the legacy worker called MCP 2.3 `ClientSession.list_resources(cursor=...)`, although the installed signature accepts keyword-only `params`. The GitHub UI preset defaults to legacy, so this is the likely cause for the screenshot; the original request-ID traceback was not present in workspace logs. Fixed pagination for both resources and prompts, and added real stdio fixture coverage for both protocol generations and absent resource capabilities.
- Reviewed the later `create_repository` screenshot. Activation is already propagated via `context_modifier`; `_tools_for_context` rebuilds the model's tools on each query iteration, and offline executor regressions prove a subsequent MCP call reaches the fake server. The 46-tool resident directory grouped actions without showing the exact qualified prefix, which plausibly contributed to the model's guessed name. Added canonical callable prefixes, explicit direct-call wording, and close-match guidance for unknown MCP names. No live GitHub or provider call was made.
- A redacted inspection of `~/.agent/mcp_servers.json` at the time found `GITHUB` configured with `oauth: false` and `bearer_token_env_var: GITHUB_TOKEN`; no credential value was printed. The user later reports correcting the environment setup and that the connection now works. The original 403 cause remains unverified because no live agent request was made and the final post-correction config was not re-inspected. The runtime resolves the configured variable to a Bearer header and rejects simultaneous OAuth and Authorization. Server-name case is preserved, so this config's canonical tool name was `mcp__GITHUB__create_repository`. The GitHub preset label incorrectly said bearer PAT while selecting OAuth; corrected it and sourced selector labels from preset definitions.
- Import review: JSON import supports multiple common client wrapper names and refuses literal Authorization values and common secret headers; import still asks for per-connector connection approval before launching/connecting. Broader literal-secret detection in stdio env values and a disabled-until-approved import preview remain possible hardening work, not implemented here.
- Credential review: static PATs are not stored in keyring; the keyring adapter stores OAuth tokens/client metadata only. The current connector UI accepts an environment-variable name, not a direct/masked token. A durable static-token vault and file fallback are not implemented. Do not copy any exposed credential values; rotate credentials pasted into chat/attachments or terminal commands.
- Added `schema manger/AGENTS.md` with project constraints and verification boundaries. Updated the overview and this log with the latest user-reported working state and remaining verification limits.
- ToolSearch supports paginated `mode="list"` output with names and one-line descriptions and no schema activation. The resident directory lists all names when they fit and groups larger catalogs. A deterministic 46-tool fixture verifies grouping; the existing synthetic directory measurement remains 1,818 characters / 631 tokens and the eight-query ranking score remains top-1 8/8, Recall@5 8/8, MRR 1.000. These remain fixture measurements, not live-use quality.
- Host timeout/Tasks guidance is separate from server descriptions. Server descriptions, instructions, tool results, resource/prompt data, and Task results are bounded and delimited with a random per-session marker. Instructions are shown once per context. Textual session/connection changes reset activation and per-session presentation/breaker state.
- Updated `memory/schema-manager-overview.md` and `schema manger/MCP_AND_CODE_INTELLIGENCE.md` with current implementation and verification status.

## Verification

- Added a regression that first reproduced the activation loss through the streaming executor; after the fix, ToolSearch activation and subsequent fake-server calls pass through both executor paths.
- `test_mcp_runtime.py`, `test_query.py`, `test_tool_orchestration.py`, `test_streaming_executor.py`, `test_ui.py`, and `test_mcp_discovery_measure.py` passed during focused verification.
- `test_mcp_runtime.py` and `test_mcp_modern_runtime.py` passed after the legacy pagination fix; no-resource servers return `unsupported_capability` in both protocol generations.
- `test_mcp_discovery_measure.py`, `test_execute.py`, and `test_mcp_runtime.py` passed after the large-directory prefix and unknown-name suggestion changes.
- `test_ui.py` passed after correcting the GitHub preset label.
- Final `bash run_offline_checks.sh` passed the full offline test sweep and `pip check` (`No broken requirements found`).
- Editor diagnostics reported no errors in edited Python files; `git diff --check` was clean.
- The timeout and unsupported-capability cases intentionally exercise local exception logging; their tracebacks in test output are expected fixture logs.

## Not Yet Verified

- No live MCP server or model-provider call was made by the agent. The GitHub 403 evidence is from a user-provided screenshot; the later working state is user-reported, not independently verified.
- Real-server descriptor-hash stability across repeated list fetches remains unverified pending explicit authorization.
- GitHub repository-creation permission requirements and the precise earlier 403 cause cannot be inferred from the screenshot. The user later reports the connector works after correcting the environment setup.
- Prior Dec 4 follow-ups remain: targeted elicitation tests for decline, malformed schemas, MRTR round limits, and `tasks/update` failures.
- Remote MCP interoperability, modern remote OAuth step-up, and Windows process-tree behavior remain unverified.
- Credential values were exposed in chat/attachments and terminal context. Revoke/rotate affected credentials before further use; never store the values in memory notes.
