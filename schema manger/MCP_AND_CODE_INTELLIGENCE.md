# MCP And Code Intelligence

Updated: 2026-12-04.

## Design

The runtime remains the host: `query.py`, `execute.py`, permissions, Task DAGs, budgets, and persistence stay authoritative. The official MCP Python SDK supplies stdio and Streamable HTTP clients; remote MCP tools are adapted to the local `Tool` contract. No agent framework replaces the existing planner or query loop.

`ToolSearch` is the always-loaded discovery entry point. A bounded resident directory exposes configured server names, user-authored descriptions, cached tool names, and status without connecting. Exact `select:<qualified-name>` and keyword search are supported; keyword matching includes parameter names. `mode="list"` pages names and one-line descriptions without activating schemas. After interactive approval, search connects only the best-matching one or two servers and activates up to five schemas. Activations accumulate within the query context and least-recently-used entries are evicted at the cap; serialized context modifiers persist activation through both executor paths. Same-response calls made before the schema was available return `activated_this_step` or `activation_pending_same_response`, independent of tool-call order. Repeated identical activation failures are deduplicated per model step, warned at two rounds, and terminate the query at four with a reason code. Each external tool call independently requires interactive approval, including in bypass-permissions mode. Server descriptions, instructions, and results are bounded and delimited with a random per-session marker; host execution guidance is separate. MCP tools are not granted to Task workers or the Phase 0 runner.

## Configuration

By default, the manager reads `~/.agent/mcp_servers.json`. `AGENT_MCP_CONFIG` can point to another user-controlled file. The file must contain an explicit `servers` object; project files are not used to launch processes.

```json
{
  "servers": {
    "tracker": {
      "description": "Issue tracking and pull requests.",
      "command": "uvx",
      "args": ["trusted-tracker-mcp-server"],
      "env": {
        "TRACKER_TOKEN": "${TRACKER_TOKEN}"
      }
    }
  }
}
```

Remote servers use Streamable HTTP and OAuth by default:

```json
{
  "servers": {
    "tracker-cloud": {
      "description": "Issue tracking and pull requests.",
      "transport": "streamable_http",
      "url": "https://mcp.example.com/mcp",
      "oauth": {
        "client_metadata_url": "https://agent.example.com/oauth/client-metadata.json",
        "redirect_uri": "http://127.0.0.1:6276/oauth/callback"
      }
    }
  }
}
```

For servers using API keys or static Bearer tokens, keep secrets in the process environment:

```json
{
  "servers": {
    "tracker-cloud": {
      "transport": "streamable_http",
      "url": "https://mcp.example.com/mcp",
      "oauth": false,
      "bearer_token_env_var": "TRACKER_TOKEN",
      "env_http_headers": {
        "X-API-Key": "TRACKER_API_KEY"
      },
      "http_headers": {
        "X-Tenant": "team-a"
      }
    }
  }
}
```

`bearer_token_env_var` adds an `Authorization: Bearer` header. `env_http_headers` maps header names to environment-variable names; values are resolved only when connecting and are never saved in connector JSON. `http_headers` is for non-secret fixed values. An `Authorization` header cannot be combined with OAuth. Missing or invalid environment values fail closed.

Without `client_metadata_url`, the OAuth SDK uses its registration compatibility path. CIMD is preferred by the current MCP authorization specification; its public metadata document must declare the exact configured redirect URI. If `redirect_uri` is omitted, the client uses an ephemeral loopback port, which is suitable for local dynamic registration. Set `"oauth": false` only for an intentionally unauthenticated remote server. The first authorization opens in the system browser from the Textual UI; tokens and client registration data are stored in the OS credential store through `keyring`. OAuth fails closed if no usable credential-store backend is available.

For a remote browser (for example, Codespaces), configure the public HTTPS callback URL on a forwarded port, for example `AGENT_MCP_OAUTH_REDIRECT_URI=https://${CODESPACE_NAME}-8765.${CODESPACE_DOMAIN}/oauth/callback`. During login, the app starts a temporary listener bound only to `127.0.0.1:8765`; forward port 8765 to that listener. Override the local port with `AGENT_MCP_OAUTH_CALLBACK_PORT` when needed. The callback validates state and issuer and shuts down with the login flow. CIMD metadata must list the exact public redirect URI; dynamic registration must allow it. Servers that disable DCR may instead use `oauth.client_id` with optional `oauth.client_secret_env` and `oauth.token_endpoint_auth_method`; the referenced secret is loaded from the process environment and pre-registered client info is stored in the OS keyring. Keep the app private and use a host with an available OS credential store. Without this setting, the existing ephemeral loopback callback remains in use.

Remote MCP URLs must use HTTPS; HTTP is accepted only for loopback development endpoints. URLs containing user information, query strings, or fragments are rejected. OAuth callbacks bind only to `127.0.0.1`, validate state, and reject a returned issuer that does not match discovered authorization-server metadata. The runtime uses MCP 2 and FastMCP 4; modern protocol and legacy-server compatibility are verified with local fixtures, not configured remote servers.

In the Textual UI, open **MCP connections** or press `Ctrl+5` to add a local stdio command or remote HTTPS endpoint, connect/disconnect a saved server, or remove its configuration. The UI confirms before launching a local process or contacting a remote endpoint. Stdio arguments are parsed as an argv list and are never passed through a shell. Connector configuration is atomically saved with mode `0600`; raw credentials are not accepted by this form. Environment-backed stdio secrets should be referenced as `${NAME}` in a manually edited user config. Removing a connector does not revoke provider-side OAuth grants.

The Textual application is the only supported Schema Manager UI. Use its MCP Connections view for connector management and approval; browser-based connector management is not included.

For stdio servers, only a small allowlist of non-secret process environment values is inherited. Other variables must be explicitly mapped. A value exactly matching `${NAME}` is resolved from the parent environment; missing variables fail closed. Commands and arguments are passed directly to the subprocess API without a shell. `cwd`, when provided, must be an existing absolute directory.

## Current Limits

- The optional code-intelligence environment is installed from `requirements-code-intel.txt` and `package.json` in this folder. Tree-Sitter symbol extraction currently covers Python, TypeScript/TSX, JavaScript, Go, and Rust; the grammar pack's broader language count is not the same as extraction coverage.
- From this directory, install with `python -m pip install -r requirements-code-intel.txt` and `npm install`. `AstGrep` patterns support Python, TypeScript, TSX, JavaScript, Go, and Rust in this runtime.
- `IndexCode` creates a private mode-0600 SQLite index under `~/.agent/code-index` (override with `AGENT_CODE_INDEX_DIR`), incrementally reuses content hashes, and reports syntax errors/skipped files. Task-scoped indexing is in-memory and contains only manifest-visible files.
- `FindCallers`/`FindCallees` are syntactic name-match candidates; `FindImports` reports syntax-level import strings. They are not a resolved graph and must never be used as proof that code is unused.
- `AstGrep` uses a pinned local CLI and is read-only. Pattern search is bounded to explicitly enumerated files; rewriting is not exposed.
- Pyright references/definitions run on demand over one project root or a Task-scope snapshot. Multi-root/worktree correctness, diagnostics, rename, and cache reuse are not implemented yet.
- Connecting a stdio server starts a configured subprocess as the current OS user; remote servers are contacted over Streamable HTTP. Per-tool permission prompts are not an OS sandbox or a server trust guarantee; select and configure trusted servers.
- The manager intentionally supports stdio and Streamable HTTP, not legacy SSE or client-specific WebSocket transports. Claude Code documents stdio, HTTP, SSE, and WebSocket; Codex documents stdio and Streamable HTTP. See [Claude Code MCP](https://docs.anthropic.com/en/docs/claude-code/mcp) and [Codex MCP](https://developers.openai.com/codex/mcp/).
- The runtime uses MCP Python SDK 2.x and FastMCP 4.2.6. Each configured server explicitly selects `protocol_generation: "modern"` or `"legacy"`; there is no silent protocol fallback. Modern connections use `server/discover`, modern request metadata, and the 2026-07-28 protocol. Legacy connections retain initialize/session behavior and legacy Streamable HTTP recovery. The direct MCP 2 runtime replaces the former subprocess worker bridge.
- Modern Tasks are server-directed: the client opts into `io.modelcontextprotocol/tasks` only when advertised by `server/discover`; `tools/call` is handled as complete, task, or input-required. Only a task result creates a durable process handle. Legacy calls stay foreground with a timeout and never create MCP handles. No per-tool `execution.taskSupport` flag is used by the runtime.
- Modern `subscriptions/listen` and legacy list-changed notifications refresh catalogs atomically. Failed refreshes preserve the last-known-good descriptors; changed descriptor hashes invalidate prior activations. Project-scoped SQLite snapshots are bounded, hashed, and shown as stale metadata after restart; cached tools are not callable until approved discovery.
- Tool schemas are checked locally, remote `$ref` resolution is rejected, and schemas/results are bounded. Tool and resource/prompt results are delimited as untrusted. Host-side MCP failures are logged locally with a request ID and sanitized typed status; server tool `isError` content remains available to the model as untrusted output. Unsupported resource/prompt capability returns `unsupported_capability`. Resources, prompts, and resource/prompt list-change refresh are integrated. Sampling, MCP Apps, resource templates, persistent per-tool approval grants, and provider-side OAuth revocation are not implemented.
- Tool discovery uses bounded local exact/keyword matching, not BM25 or a third-party gateway. Only selected schemas are sent to the model. The directory includes full small-catalog names and grouped summaries for larger catalogs; list mode provides pagination without activation. Directory context is re-injected after compaction. A deterministic synthetic fixture currently measures 1,818 characters / 631 tokens for `groq/openai/gpt-oss-120b`; eight labeled capability queries produce top-1 8/8, Recall@5 8/8, MRR 1.000. This is a small fixture benchmark, not live-use recall or production telemetry. Real-server hash stability is unverified until explicitly authorized repeated fetches.
- OAuth uses the MCP SDK and OS keyring with issuer validation and pre-registered client issuer binding. The app maps auth failures to bounded model-facing states. Live modern OAuth step-up/interoperability has not been verified. Modern `InputRequiredResult` and durable Task elicitation are host-mediated with bounded rounds; targeted decline, malformed-schema, MRTR round-limit, and `tasks/update` failure tests remain. Modern `x-mcp-header` annotations are validated before registration but are not currently applied to HTTP headers.
- Offline MCP 2 stdio fixtures cover discovery, Tasks lifecycle, resources/prompts, subscriptions, input-required, unknown-result failure, and legacy synchronous behavior. No configured remote MCP server or live provider was contacted. Windows process-tree termination remains unverified.
- The current coordinator deliberately does not pass MCP capabilities to child workers.

## Existing Code-Intelligence Layer

`tools/search.py` provides bounded literal `Grep` and filename `Glob` over the project, excluding common generated and credential-like paths. Task-worker searches are restricted to each worker's declared file manifest. `tools/code_intelligence.py` provides Python `GetEditContext`, optional Jedi references, tested Pyright references/definition, Tree-Sitter symbols/imports/static call candidates and a token-bounded map, plus bounded ast-grep structural search. Persistent indexes are parent-only; Task queries use manifest-limited in-memory indexes/snapshots. All file outputs distinguish syntax candidates from semantic results. `Edit` retains the read-before-write and stale-file checks. `loop_guard.py` warns on repeated actions, and warnings now reach the model before a hard block.

The headless index and map are not the Aider RepoMap implementation or a complete resolved call graph. Pyright is a real LSP-backed Python navigation layer, but there is still no semantic rename or diagnostics UI. Jedi remains an optional fallback. The existing top-level `aider_mcp_server.py` is not wired into this runtime and its auto-commit behavior is not used here.

## Next Evaluation

1. Run the complete `test_*.py` offline suite with `bash run_offline_checks.sh`; the script ends with `pip check`. Repair any reproducible failures rather than silently skipping scripts.
2. After explicit authorization, exercise a trusted local reference stdio server and separately validate remote modern OAuth. Do not use credentials or a live provider in offline tests.
3. Measure directory tokens, search recall, reference recall, and edit correctness for AST/Jedi, Pyright, and the static index. Keep unknown/dynamic references explicit; do not make safe-delete decisions from a static candidate graph.
4. Validate Pyright on multi-root and detached-worktree cases before adding persistent LSP session reuse or diagnostics.
5. Keep embedding search and large agent frameworks optional. They overlap with existing search, workflow, and orchestration layers and should be justified by measured task gaps.

No performance, security, language-coverage, or upstream-maintenance claims from pasted research are treated as verified local evidence.
