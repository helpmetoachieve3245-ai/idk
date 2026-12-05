"""Offline MCP lifecycle and permission tests using a fake stdio server."""
import asyncio
import hashlib
import json
import os
import tempfile
import time
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from types import SimpleNamespace
from urllib.parse import urlencode, urlsplit
from unittest.mock import patch

import httpx
import mcp_runtime
from mcp.client import streamable_http as sdk_streamable_http
from mcp.client.auth.exceptions import OAuthRegistrationError
from execute import execute_tool
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken
from query import _tools_for_context
from registry import clear, find, register, unregister
from state import AppState, FileStateCache, ToolPermissionContext
from store import Store
from tool import ToolUseContext


_REAL_CLIENT_SESSION = mcp_runtime.ClientSession


class FakeSession:
    def __init__(self, _read_stream, _write_stream, **kwargs):
        self.calls = []
        self.message_handler = kwargs.get("message_handler")

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    async def initialize(self):
        return None

    async def list_tools(self):
        return SimpleNamespace(tools=[
            SimpleNamespace(
                name="create_issue",
                description="Create an issue in the project tracker.",
                inputSchema={
                    "type": "object",
                    "properties": {"title": {"type": "string"}},
                    "required": ["title"],
                    "additionalProperties": False,
                },
            ),
            SimpleNamespace(
                name="search_issues",
                description="Search issues in the project tracker.",
                inputSchema={
                    "type": "object",
                    "properties": {"query": {"type": "string", "description": "search query text"}},
                },
            ),
            SimpleNamespace(
                name="list_projects",
                description="List available workspaces.",
                inputSchema={"type": "object", "properties": {}},
            ),
        ])

    async def call_tool(self, name, arguments):
        self.calls.append((name, arguments))
        return SimpleNamespace(
            content=[SimpleNamespace(text="created")],
            structuredContent={"ok": True},
            isError=False,
        )


class FailingInitSession(FakeSession):
    async def initialize(self):
        raise BaseExceptionGroup("simulated AnyIO transport failure", [
            asyncio.CancelledError("transport cancelled after OAuth failure"),
            OAuthRegistrationError("Registration failed: 404 404 page not found"),
        ])


class LocalLegacyHTTPProtocol:
    def __init__(self) -> None:
        self.sessions = []
        self.tool_list_sessions = []
        self.resumption_ids = []
        self.pending_request_id = None

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            raise AssertionError(f"Unexpected ASGI scope: {scope['type']}")
        headers = {
            key.decode("latin1").lower(): value.decode("latin1")
            for key, value in scope["headers"]
        }

        async def respond(status, body=b"", extra_headers=()):
            response_headers = list(extra_headers)
            if body and not any(key.lower() == b"content-type" for key, _ in response_headers):
                response_headers.append((b"content-type", b"application/json"))
            await send({
                "type": "http.response.start",
                "status": status,
                "headers": response_headers,
            })
            await send({"type": "http.response.body", "body": body})

        if scope["method"] == "GET":
            event_id = headers.get("last-event-id")
            if event_id is None:
                await respond(405, extra_headers=((b"allow", b"POST, DELETE"),))
                return
            self.resumption_ids.append(event_id)
            response = {
                "jsonrpc": "2.0",
                "id": self.pending_request_id,
                "result": {"tools": []},
            }
            body = (
                f"id: {event_id}\nevent: message\ndata: "
                f"{json.dumps(response, separators=(',', ':'))}\n\n"
            ).encode("utf-8")
            await respond(200, body, ((b"content-type", b"text/event-stream"),))
            return

        if scope["method"] == "DELETE":
            await respond(200)
            return

        if scope["method"] != "POST":
            await respond(405)
            return

        request_body = bytearray()
        while True:
            message = await receive()
            request_body.extend(message.get("body", b""))
            if not message.get("more_body", False):
                break
        request = json.loads(request_body or b"{}")
        method = request.get("method")
        session_id = headers.get("mcp-session-id")

        if method == "initialize":
            session_id = f"offline-session-{len(self.sessions) + 1}"
            self.sessions.append(session_id)
            result = {
                "protocolVersion": request.get("params", {}).get("protocolVersion", "2025-11-25"),
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "offline-legacy-fixture", "version": "1.0"},
            }
            body = json.dumps({
                "jsonrpc": "2.0", "id": request["id"], "result": result,
            }).encode("utf-8")
            await respond(200, body, (
                (b"mcp-session-id", session_id.encode("ascii")),
                (b"mcp-protocol-version", result["protocolVersion"].encode("ascii")),
            ))
            return

        if method == "notifications/initialized":
            await respond(202)
            return

        if method == "tools/list":
            self.tool_list_sessions.append(session_id)
            self.pending_request_id = request["id"]
            body = b"id: offline-tools-event-1\nevent: message\ndata:\n\n"
            await respond(200, body, ((b"content-type", b"text/event-stream"),))
            return

        await respond(400, json.dumps({
            "jsonrpc": "2.0",
            "id": request.get("id"),
            "error": {"code": -32601, "message": f"Unknown method: {method}"},
        }).encode("utf-8"))


def make_context(root: str) -> ToolUseContext:
    state = AppState(
        messages=[],
        tool_permission_context=ToolPermissionContext(mode="bypassPermissions"),
        read_file_cache=FileStateCache(),
    )
    return ToolUseContext(
        get_app_state=lambda: state,
        set_app_state=lambda _update: None,
        read_file_state=state.read_file_cache,
        project_root=root,
    )


async def main() -> None:
    canonical_schema_a = {
        "type": "object",
        "properties": {"name": {"type": "string"}, "private": {"type": "boolean"}},
        "required": ["name"],
    }
    canonical_schema_b = {
        "required": ["name"],
        "properties": {"private": {"type": "boolean"}, "name": {"type": "string"}},
        "type": "object",
    }
    assert mcp_runtime.MCPManager._descriptor_hash(
        "github", "create_repository", "Create a repository.", canonical_schema_a,
    ) == mcp_runtime.MCPManager._descriptor_hash(
        "github", "create_repository", "Create a repository.", canonical_schema_b,
    )

    dcr_error = mcp_runtime.format_connection_error(
        RuntimeError("Registration failed: 404 404 page not found"),
    )
    assert "Dynamic Client Registration" in dcr_error
    assert "client_metadata_url" in dcr_error
    assert "executable" in mcp_runtime.format_connection_error(FileNotFoundError())
    assert "timed out" in mcp_runtime.format_connection_error(
        httpx.ConnectTimeout("connection timed out"),
    )
    assert "Could not reach the MCP endpoint" in mcp_runtime.format_connection_error(
        httpx.ConnectError("connection failed"),
    )
    for status_code, expected_state in ((401, "needs_auth"), (403, "insufficient_scope")):
        request = httpx.Request("POST", "https://mcp.example.test/mcp")
        response = httpx.Response(
            status_code,
            request=request,
            headers={
                "WWW-Authenticate": (
                    'Bearer resource_metadata="https://auth.example.test/prm", '
                    'scope="secret-scope"'
                ),
            },
        )
        classification = mcp_runtime.safe_mcp_error(httpx.HTTPStatusError(
            "sensitive provider body",
            request=request,
            response=response,
        ))
        assert classification["status"] == expected_state
        assert "secret-scope" not in classification["message"]
        assert "auth.example.test" not in classification["message"]
    oauth_failure = mcp_runtime.safe_mcp_error(
        OAuthRegistrationError("registration response contains a secret token"),
    )
    assert oauth_failure["status"] == "auth_failed"
    assert "secret token" not in oauth_failure["message"]
    print("✅ MCP auth failures are classified without exposing challenges or provider text")
    for invalid_headers in (
        {"oauth": False, "http_headers": {"bad header": "value"}},
        {"oauth": False, "http_headers": {"Host": "mcp.example.test"}},
        {"oauth": False, "http_headers": {"X-Mode": "a", "x-mode": "b"}},
        {"http_headers": {"Authorization": "Bearer token"}},
    ):
        try:
            mcp_runtime._validate_remote_http_headers(invalid_headers)
            raise AssertionError("invalid or conflicting MCP HTTP headers accepted")
        except ValueError:
            pass

    assert mcp_runtime._validate_remote_url("https://mcp.example.test/mcp") == "https://mcp.example.test/mcp"
    assert mcp_runtime._validate_remote_url("http://127.0.0.1:8000/mcp") == "http://127.0.0.1:8000/mcp"
    for unsafe_url in (
        "http://mcp.example.test/mcp",
        "https://user:secret@mcp.example.test/mcp",
        "https://mcp.example.test/mcp?token=secret",
    ):
        try:
            mcp_runtime._validate_remote_url(unsafe_url)
            raise AssertionError(f"unsafe remote URL accepted: {unsafe_url}")
        except ValueError:
            pass

    provider = SimpleNamespace(context=SimpleNamespace(
        oauth_metadata=SimpleNamespace(issuer="https://login.example.test/"),
        auth_server_url="https://login.example.test/",
    ))
    mcp_runtime._validate_callback_issuer("https://login.example.test/", provider)
    try:
        mcp_runtime._validate_callback_issuer("https://attacker.example.test/", provider)
        raise AssertionError("mismatched OAuth issuer was accepted")
    except RuntimeError as error:
        assert "issuer did not match" in str(error)
    assert mcp_runtime._validate_redirect_uri(
        "https://agent.example.test/oauth/callback",
    ) == (None, None, "/oauth/callback")
    for invalid_redirect in (
        "http://agent.example.test/oauth/callback",
        "https://agent.example.test/other",
        "https://agent.example.test/oauth/callback?next=/",
    ):
        try:
            mcp_runtime._validate_redirect_uri(invalid_redirect)
            raise AssertionError(f"invalid OAuth redirect URI accepted: {invalid_redirect}")
        except ValueError:
            pass

    callback = mcp_runtime.LoopbackOAuthCallback()
    original_browser_open = mcp_runtime.webbrowser.open
    mcp_runtime.webbrowser.open = lambda _url: True
    try:
        await callback.start()
        await callback.redirect("https://login.example.test/authorize?state=expected-state")
        callback_port = urlsplit(callback.redirect_uri).port

        async def send_callback(parameters: dict[str, str]) -> bytes:
            reader, writer = await asyncio.open_connection("127.0.0.1", callback_port)
            query = urlencode(parameters)
            writer.write(
                f"GET /oauth/callback?{query} HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{callback_port}\r\n\r\n".encode("ascii"),
            )
            await writer.drain()
            response = await reader.read()
            writer.close()
            await writer.wait_closed()
            return response

        rejected = await send_callback({"code": "wrong", "state": "wrong-state"})
        assert b"400 Bad Request" in rejected
        accepted = await send_callback({
            "code": "auth-code",
            "state": "expected-state",
            "iss": "https://login.example.test/",
        })
        assert b"200 OK" in accepted
        result = await callback.wait_for_callback()
        assert (result.code, result.state, result.issuer) == (
            "auth-code", "expected-state", "https://login.example.test/",
        )
    finally:
        await callback.close()
        mcp_runtime.webbrowser.open = original_browser_open
    print("✅ OAuth callback validates loopback state and captures issuer")

    public_callback = mcp_runtime.LoopbackOAuthCallback(
        "https://agent.example.test/oauth/callback",
        local_port=0,
    )
    published_urls = []

    async def publish_authorization_url(url: str) -> None:
        published_urls.append(url)

    try:
        await public_callback.start()
        await public_callback.redirect(
            "https://login.example.test/authorize?state=public-state",
            redirect_handler=publish_authorization_url,
        )
        assert published_urls == [
            "https://login.example.test/authorize?state=public-state",
        ]
        public_port = public_callback._server.sockets[0].getsockname()[1]

        async def send_public_callback(parameters: dict[str, str]) -> bytes:
            reader, writer = await asyncio.open_connection("127.0.0.1", public_port)
            query = urlencode(parameters)
            writer.write(
                f"GET /oauth/callback?{query} HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{public_port}\r\n\r\n".encode("ascii"),
            )
            await writer.drain()
            response = await reader.read()
            writer.close()
            await writer.wait_closed()
            return response

        rejected = await send_public_callback({"code": "wrong", "state": "wrong-state"})
        assert b"400 Bad Request" in rejected
        accepted = await send_public_callback({
            "code": "auth-code",
            "state": "public-state",
            "iss": "https://login.example.test/",
        })
        assert b"200 OK" in accepted
        assert b"Authorization complete" in accepted
        replay = await send_public_callback({
            "code": "replayed-code",
            "state": "public-state",
        })
        assert b"400 Bad Request" in replay
        result = await public_callback.wait_for_callback()
        assert (result.code, result.state, result.issuer) == (
            "auth-code", "public-state", "https://login.example.test/",
        )
    finally:
        await public_callback.close()
    print("✅ Public OAuth callback validates state and delivers the authorization code")

    class FakeKeyring:
        values = {}

        def get_password(self, service, account):
            return self.values.get((service, account))

        def set_password(self, service, account, value):
            self.values[(service, account)] = value

    fake_keyring = FakeKeyring()
    original_keyring = mcp_runtime.KeyringTokenStorage._keyring
    mcp_runtime.KeyringTokenStorage._keyring = staticmethod(lambda: fake_keyring)
    try:
        storage = mcp_runtime.KeyringTokenStorage("test-server:test-endpoint")
        token = OAuthToken(access_token="access-token", refresh_token="refresh-token")
        client_info = OAuthClientInformationFull(
            client_id="client-id",
            redirect_uris=["http://127.0.0.1:12345/oauth/callback"],
        )
        await storage.set_tokens(token)
        await storage.set_client_info(client_info)
        assert await storage.get_tokens() == token
        assert await storage.get_client_info() == client_info
    finally:
        mcp_runtime.KeyringTokenStorage._keyring = staticmethod(original_keyring)
    print("✅ OAuth tokens and registration data round-trip through credential storage")

    try:
        mcp_runtime.MCPManager._validate_tool_schema({
            "type": "object",
            "properties": {"value": {"$ref": "https://example.invalid/schema"}},
        })
        raise AssertionError("remote schema references should be rejected")
    except ValueError as error:
        assert "Remote MCP schema references" in str(error)

    original_stdio_client = mcp_runtime.stdio_client
    original_http_client = mcp_runtime.streamable_http_client
    original_client_session = mcp_runtime.ClientSession
    fake_sessions = []
    captured_http_headers = []

    @asynccontextmanager
    async def fake_stdio_client(_params):
        yield object(), object()

    @asynccontextmanager
    async def fake_http_client(url, *, http_client):
        assert url == "https://mcp.example.test/mcp"
        assert http_client is not None
        captured_http_headers.append(dict(http_client.headers))
        yield object(), object(), lambda: None

    def fake_client_session(read_stream, write_stream, **kwargs):
        session = FakeSession(read_stream, write_stream)
        session.message_handler = kwargs.get("message_handler")
        fake_sessions.append(session)
        return session

    mcp_runtime.stdio_client = fake_stdio_client
    mcp_runtime.streamable_http_client = fake_http_client
    mcp_runtime.ClientSession = fake_client_session
    clear()
    try:
        with tempfile.TemporaryDirectory() as root:
            config_path = os.path.join(root, "mcp.json")
            with open(config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "tracker": {
                            "description": "Issue tracking and pull requests.",
                            "command": "trusted-server",
                            "args": ["--stdio"],
                        },
                        "calendar": {
                            "description": "Calendar and scheduling.",
                            "command": "unused-server",
                            "args": [],
                        },
                    },
                }, target)

            partial_config_path = os.path.join(root, "partial-descriptors-mcp.json")
            with open(partial_config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "collision.server": {"command": "first-server", "args": []},
                        "collision_server": {"command": "second-server", "args": []},
                    },
                }, target)

            class PartialDescriptorSession(FakeSession):
                def __init__(self, read_stream, write_stream, **kwargs):
                    super().__init__(read_stream, write_stream, **kwargs)
                    fake_sessions.append(self)

                async def list_tools(self):
                    return SimpleNamespace(tools=[
                        SimpleNamespace(
                            name="read.file",
                            description="Read file data.",
                            inputSchema={"type": "object", "properties": {}},
                        ),
                        SimpleNamespace(
                            name="read_file",
                            description="Read a file.",
                            inputSchema={"type": "object", "properties": {}},
                        ),
                        SimpleNamespace(
                            name="valid_tool",
                            description="Valid descriptor remains available.",
                            inputSchema={"type": "object", "properties": {}},
                        ),
                        SimpleNamespace(
                            name="invalid_tool",
                            description="Bad schema must not take down the connector.",
                            inputSchema={"type": "array", "items": {"type": "string"}},
                        ),
                    ])

            previous_client_session = mcp_runtime.ClientSession
            mcp_runtime.ClientSession = PartialDescriptorSession
            partial_manager = mcp_runtime.MCPManager(partial_config_path)
            partial_store = Store(os.path.join(root, "partial-catalog.db"))
            partial_manager.bind_catalog_store(partial_store, root)
            restarted_partial_manager = None
            partial_manager_closed = False
            try:
                await partial_manager.connect()
                assert partial_manager.connected
                assert len(partial_manager._connections) == 2
                assert len(partial_manager._tools) == 6
                names = list(partial_manager._tools)
                assert len(names) == len(set(names))
                assert "mcp__tracker__create_issue" not in names
                assert any("read_file" in name for name in names)
                print("✅ Sanitized-name collisions are disambiguated and invalid descriptors are isolated")
                target_tool = next(
                    tool for tool in partial_manager._tools.values()
                    if tool.mcp_info["serverName"] == "collision.server"
                    and tool.mcp_info["toolName"] == "read_file"
                )
                target_name = target_tool.name
                await partial_manager.close()
                partial_manager_closed = True
                sessions_before_restart_search = len(fake_sessions)
                restarted_partial_manager = mcp_runtime.MCPManager(partial_config_path)
                restarted_partial_manager.bind_catalog_store(partial_store, root)
                restart_result = await restarted_partial_manager.search_and_activate(
                    f"select:{target_name}", make_context(root),
                )
                assert target_name in restart_result
                assert list(restarted_partial_manager._connections) == ["collision.server"]
                assert len(fake_sessions) == sessions_before_restart_search + 1
                print("✅ Exact selection resolves persisted collision-safe names after restart")
            finally:
                if restarted_partial_manager is not None:
                    await restarted_partial_manager.close()
                if not partial_manager_closed:
                    await partial_manager.close()
                partial_store.close()
                mcp_runtime.ClientSession = previous_client_session
                fake_sessions.clear()

            os.environ["MCP_TEST_TOKEN"] = "test-token"
            assert mcp_runtime.MCPManager._server_environment({
                "TRACKER_TOKEN": "${MCP_TEST_TOKEN}",
            })["TRACKER_TOKEN"] == "test-token"
            assert "MCP_TEST_TOKEN" not in mcp_runtime.MCPManager._server_environment({})
            del os.environ["MCP_TEST_TOKEN"]

            remote_config_path = os.path.join(root, "remote-mcp.json")
            previous_http_env = {
                name: os.environ.get(name)
                for name in ("MCP_TEST_BEARER", "MCP_TEST_API_KEY")
            }
            os.environ["MCP_TEST_BEARER"] = "test-bearer-secret"
            os.environ["MCP_TEST_API_KEY"] = "test-api-secret"
            with open(remote_config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "remote": {
                            "transport": "streamable_http",
                            "url": "https://mcp.example.test/mcp",
                            "oauth": False,
                            "http_headers": {"X-Tenant": "test-team"},
                            "env_http_headers": {"X-API-Key": "MCP_TEST_API_KEY"},
                            "bearer_token_env_var": "MCP_TEST_BEARER",
                        },
                    },
                }, target)
            remote_manager = mcp_runtime.MCPManager(remote_config_path)
            remote_manager.save_server_config("local-added", {
                "command": "trusted-server",
                "args": ["--stdio"],
            })
            saved_config = json.loads(open(remote_config_path, encoding="utf-8").read())
            assert "local-added" in saved_config["servers"]
            assert os.stat(remote_config_path).st_mode & 0o777 == 0o600
            remote_manager.remove_server_config("local-added")
            await remote_manager.connect(["remote"])
            assert remote_manager.connected
            assert "mcp__remote__create_issue" in remote_manager._tools
            remote_config_text = open(remote_config_path, encoding="utf-8").read()
            assert "test-bearer-secret" not in remote_config_text
            assert "test-api-secret" not in remote_config_text
            assert captured_http_headers[0]["authorization"] == "Bearer test-bearer-secret"
            assert captured_http_headers[0]["x-api-key"] == "test-api-secret"
            assert captured_http_headers[0]["x-tenant"] == "test-team"
            await remote_manager.close()
            for name, value in previous_http_env.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            fake_sessions.clear()
            print("✅ Streamable HTTP connects through the existing tool adapter")

            oauth_config_path = os.path.join(root, "oauth-mcp.json")
            with open(oauth_config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "oauth": {
                            "transport": "streamable_http",
                            "url": "https://mcp.example.test/mcp",
                        },
                    },
                }, target)
            oauth_manager = mcp_runtime.MCPManager(oauth_config_path)
            original_keyring = mcp_runtime.KeyringTokenStorage._keyring

            def unavailable_keyring():
                raise RuntimeError("OAuth requires an available OS credential-store backend")

            try:
                mcp_runtime.KeyringTokenStorage._keyring = staticmethod(unavailable_keyring)
                try:
                    await oauth_manager.connect(["oauth"])
                    raise AssertionError("OAuth connected without secure token storage")
                except RuntimeError as error:
                    assert "available OS credential-store backend" in str(error)
                assert not oauth_manager.connected
                assert not fake_sessions
                mcp_runtime.KeyringTokenStorage._keyring = staticmethod(
                    lambda: fake_keyring,
                )
                await oauth_manager.connect(["oauth"])
                assert oauth_manager.connected
                assert "mcp__oauth__create_issue" in oauth_manager._tools
                await oauth_manager.close()
                fake_sessions.clear()
            finally:
                mcp_runtime.KeyringTokenStorage._keyring = staticmethod(original_keyring)
            print("✅ OAuth-enabled remote connection initializes without a live login")

            static_oauth_path = os.path.join(root, "static-oauth-mcp.json")
            static_secret = "synthetic-test-secret"
            previous_client_secret = os.environ.get("MCP_TEST_CLIENT_SECRET")
            os.environ["MCP_TEST_CLIENT_SECRET"] = static_secret
            with open(static_oauth_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "registered": {
                            "transport": "streamable_http",
                            "url": "https://mcp.example.test/mcp",
                            "oauth": {
                                "client_id": "registered-client-id",
                                "issuer": "https://login.example.test/",
                                "client_secret_env": "MCP_TEST_CLIENT_SECRET",
                                "token_endpoint_auth_method": "client_secret_basic",
                            },
                        },
                    },
                }, target)
            static_manager = mcp_runtime.MCPManager(static_oauth_path)
            static_original_keyring = mcp_runtime.KeyringTokenStorage._keyring
            mcp_runtime.KeyringTokenStorage._keyring = staticmethod(lambda: fake_keyring)
            try:
                await static_manager.connect(["registered"])
                credential_identity = (
                    "https://mcp.example.test/mcp\0client_id:registered-client-id"
                    "\0issuer:https://login.example.test/"
                )
                endpoint_key = hashlib.sha256(
                    credential_identity.encode("utf-8"),
                ).hexdigest()[:24]
                storage = mcp_runtime.KeyringTokenStorage(f"registered:{endpoint_key}")
                client_info = await storage.get_client_info()
                assert client_info is not None
                assert client_info.client_id == "registered-client-id"
                assert client_info.client_secret == static_secret
                assert client_info.issuer == "https://login.example.test/"
                assert client_info.token_endpoint_auth_method == "client_secret_basic"
                with open(static_oauth_path, encoding="utf-8") as source:
                    assert static_secret not in source.read()
                await static_manager.close()
            finally:
                mcp_runtime.KeyringTokenStorage._keyring = staticmethod(static_original_keyring)
                if previous_client_secret is None:
                    os.environ.pop("MCP_TEST_CLIENT_SECRET", None)
                else:
                    os.environ["MCP_TEST_CLIENT_SECRET"] = previous_client_secret
            print("✅ Pre-registered OAuth client secrets are seeded from env into keyring")

            cleanup_errors = []

            @asynccontextmanager
            async def tracking_http_client(_url, *, http_client):
                assert http_client is not None
                try:
                    yield object(), object(), lambda: None
                except BaseException as error:
                    cleanup_errors.append(type(error).__name__)
                    raise

            failed_manager = mcp_runtime.MCPManager(oauth_config_path)
            original_client_session = mcp_runtime.ClientSession
            original_streamable_http_client = mcp_runtime.streamable_http_client
            original_keyring = mcp_runtime.KeyringTokenStorage._keyring
            mcp_runtime.ClientSession = FailingInitSession
            mcp_runtime.streamable_http_client = tracking_http_client
            mcp_runtime.KeyringTokenStorage._keyring = staticmethod(lambda: fake_keyring)
            try:
                try:
                    await failed_manager.connect(["oauth"])
                    raise AssertionError("failing MCP initialization unexpectedly connected")
                except OAuthRegistrationError as error:
                    assert "Registration failed: 404" in str(error)
                assert cleanup_errors == []
                assert not failed_manager.connected
            finally:
                await failed_manager.close()
                mcp_runtime.ClientSession = original_client_session
                mcp_runtime.streamable_http_client = original_streamable_http_client
                mcp_runtime.KeyringTokenStorage._keyring = staticmethod(original_keyring)
            print("✅ Failed MCP initialization closes with the original error")

            multi_config_path = os.path.join(root, "multi-mcp.json")
            with open(multi_config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "tracker": {"command": "tracker-server", "args": []},
                        "calendar": {"command": "calendar-server", "args": []},
                    },
                }, target)
            multi_manager = mcp_runtime.MCPManager(multi_config_path)
            await multi_manager.connect()
            assert len(multi_manager._connections) == 2
            await multi_manager.disconnect_server("tracker")
            assert set(multi_manager._connections) == {"calendar"}
            assert find("mcp__tracker__create_issue") is None
            assert find("mcp__calendar__create_issue") is not None
            assert multi_manager.connected
            await multi_manager.close()
            fake_sessions.clear()
            print("✅ Disconnecting one server leaves other MCP connections active")

            bound_config_path = os.path.join(root, "task-bound-mcp.json")
            with open(bound_config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "bound": {"command": "bound-server", "args": []},
                    },
                }, target)
            context_owners = {}

            @asynccontextmanager
            async def task_bound_stdio(_params):
                context_owners["enter"] = asyncio.current_task()
                try:
                    yield object(), object()
                finally:
                    context_owners["exit"] = asyncio.current_task()

            original_bound_stdio = mcp_runtime.stdio_client
            mcp_runtime.stdio_client = task_bound_stdio
            bound_manager = mcp_runtime.MCPManager(bound_config_path)
            try:
                await asyncio.create_task(bound_manager.connect(["bound"]))
                await asyncio.create_task(bound_manager.disconnect_server("bound"))
                assert context_owners["enter"] is context_owners["exit"]
            finally:
                await bound_manager.close()
                mcp_runtime.stdio_client = original_bound_stdio
                fake_sessions.clear()
            print("✅ MCP transport context is closed by its owning task")

            task_capability_path = os.path.join(root, "task-capability-mcp.json")
            with open(task_capability_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {
                        "task-capable": {"command": "task-capable-server", "args": []},
                    },
                }, target)

            class TaskCapabilitySession(FakeSession):
                def __init__(self, read_stream, write_stream, **kwargs):
                    super().__init__(read_stream, write_stream, **kwargs)
                    fake_sessions.append(self)

                async def initialize(self):
                    return SimpleNamespace(capabilities=SimpleNamespace(
                        tasks=SimpleNamespace(requests=SimpleNamespace(
                            tools=SimpleNamespace(
                                call=SimpleNamespace(),
                            ),
                        )),
                    ))

                async def list_tools(self):
                    return SimpleNamespace(tools=[])

            mcp_runtime.ClientSession = TaskCapabilitySession
            mcp_runtime.stdio_client = task_bound_stdio
            capability_manager = mcp_runtime.MCPManager(task_capability_path)
            try:
                await capability_manager.connect(["task-capable"])
                capability_connection = capability_manager._connections["task-capable"]
                assert not capability_connection.tasks_extension_supported
                capability_connection.remote_task_ids.add("status-notification-task")
                timestamp = datetime.now(timezone.utc).isoformat()
                status_notification = mcp_runtime.mcp_types.TaskStatusNotification.model_validate({
                    "method": "notifications/tasks/status",
                    "params": {
                        "taskId": "status-notification-task",
                        "status": "completed",
                        "createdAt": timestamp,
                        "lastUpdatedAt": timestamp,
                        "ttl": 60_000,
                        "pollInterval": 1,
                    },
                })
                await fake_sessions[-1].message_handler(
                    SimpleNamespace(root=status_notification),
                )
                await capability_connection.wait_for_task_status(
                    "status-notification-task", 0.1,
                )
                assert capability_connection.task_status_updates[
                    "status-notification-task"
                ]["status"] == "completed"
            finally:
                await capability_manager.close()
                mcp_runtime.ClientSession = original_client_session
                mcp_runtime.stdio_client = original_bound_stdio
                fake_sessions.clear()
            print("✅ Legacy task capability does not enable modern MCP background handles")

            class ResourcePromptSession(FakeSession):
                def __init__(self, read_stream, write_stream, **kwargs):
                    super().__init__(read_stream, write_stream, **kwargs)
                    fake_sessions.append(self)

                async def initialize(self):
                    return SimpleNamespace(capabilities=SimpleNamespace(
                        resources=SimpleNamespace(),
                        prompts=SimpleNamespace(),
                    ), instructions="Use the catalog server for its own resource index.")

                async def list_tools(self):
                    return SimpleNamespace(tools=[])

                async def list_resources(self, *, params=None):
                    cursor = getattr(params, "cursor", None)
                    resource = SimpleNamespace(
                        uri=("docs://guide/start" if cursor is None else "docs://guide/next"),
                        name=("Start guide" if cursor is None else "Next guide"),
                        description="Untrusted resource description",
                        mimeType="text/plain",
                    )
                    return SimpleNamespace(
                        resources=[resource],
                        nextCursor="page-2" if cursor is None else None,
                    )

                async def read_resource(self, uri):
                    return SimpleNamespace(contents=[SimpleNamespace(
                        uri=uri,
                        mimeType="text/plain",
                        text="Untrusted resource body",
                    )])

                async def list_prompts(self, *, params=None):
                    return SimpleNamespace(prompts=[SimpleNamespace(
                        name="summarize_document",
                        description="Untrusted prompt description",
                        arguments=[SimpleNamespace(
                            name="document",
                            description="Document text",
                            required=True,
                        )],
                    )], nextCursor=None)

                async def get_prompt(self, name, arguments=None):
                    return SimpleNamespace(
                        description="Untrusted prompt description",
                        messages=[SimpleNamespace(
                            role="user",
                            content=SimpleNamespace(
                                type="text",
                                text=f"Summarize: {arguments['document']}",
                            ),
                        )],
                    )

            catalog_config_path = os.path.join(root, "resource-prompt-mcp.json")
            with open(catalog_config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {"catalog": {"command": "catalog-server", "args": []}},
                }, target)
            mcp_runtime.ClientSession = ResourcePromptSession
            mcp_runtime.stdio_client = task_bound_stdio
            catalog_manager = mcp_runtime.MCPManager(catalog_config_path)
            try:
                await catalog_manager.connect(["catalog"])
                assert catalog_manager._connections["catalog"].resources_available
                assert catalog_manager._connections["catalog"].prompts_available
                catalog_directory = catalog_manager.model_directory()
                assert "resources available" in catalog_directory
                assert "Use the catalog server" not in catalog_directory
                resource_discovery_context = make_context(root)
                resource_search = await catalog_manager.search_and_activate(
                    "catalog", resource_discovery_context,
                )
                assert "ListMcpResources" in resource_search
                assert "[UNTRUSTED MCP INSTRUCTIONS BEGIN" in resource_search
                assert "[UNTRUSTED MCP INSTRUCTIONS END" in resource_search
                assert resource_search.count("Trusted host note:") == 1
                repeated_resource_search = await catalog_manager.search_and_activate(
                    "catalog", resource_discovery_context,
                )
                assert "UNTRUSTED MCP INSTRUCTIONS" not in repeated_resource_search
                assert "Trusted host note:" not in repeated_resource_search
                assert len(await catalog_manager.list_resources("catalog", limit=5)) == 2
                resource_content = await catalog_manager.read_resource(
                    "catalog", "docs://guide/start",
                )
                assert resource_content["contents"][0]["text"] == "Untrusted resource body"
                assert len(await catalog_manager.list_prompts("catalog")) == 1
                prompt_content = await catalog_manager.get_prompt(
                    "catalog", "summarize_document", {"document": "a report"},
                )
                assert prompt_content["untrusted"] is True
                assert "Summarize: a report" in prompt_content["messages"][0]["content_json"]

                from mcp_tools import (
                    GetMcpPromptTool, ListMcpPromptsTool, ListMcpResourcesTool,
                    ReadMcpResourceTool,
                )
                resource_context = make_context(root)
                resource_context.mcp_manager = catalog_manager
                register(ListMcpResourcesTool)
                register(ReadMcpResourceTool)
                register(ListMcpPromptsTool)
                register(GetMcpPromptTool)
                listed_resources = await execute_tool({
                    "id": "list-mcp-resources",
                    "name": "ListMcpResources",
                    "input": {"server": "catalog"},
                }, resource_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
                assert not listed_resources.is_error
                assert "[UNTRUSTED MCP DATA BEGIN" in listed_resources.result_message.content
                assert "[UNTRUSTED MCP DATA END" in listed_resources.result_message.content
                read_resource_result = await execute_tool({
                    "id": "read-mcp-resource",
                    "name": "ReadMcpResource",
                    "input": {"server": "catalog", "uri": "docs://guide/start"},
                }, resource_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
                assert not read_resource_result.is_error
                assert "Untrusted resource body" in read_resource_result.result_message.content
                listed_prompts = await execute_tool({
                    "id": "list-mcp-prompts",
                    "name": "ListMcpPrompts",
                    "input": {"server": "catalog"},
                }, resource_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
                assert not listed_prompts.is_error
                assert "summarize_document" in listed_prompts.result_message.content
                fetched_prompt = await execute_tool({
                    "id": "get-mcp-prompt",
                    "name": "GetMcpPrompt",
                    "input": {
                        "server": "catalog",
                        "name": "summarize_document",
                        "arguments": {"document": "a report"},
                    },
                }, resource_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
                assert not fetched_prompt.is_error
                assert "[UNTRUSTED MCP DATA BEGIN" in fetched_prompt.result_message.content
                assert "[UNTRUSTED MCP DATA END" in fetched_prompt.result_message.content
                assert "Summarize: a report" in fetched_prompt.result_message.content

                catalog_manager._connections["catalog"].resources_available = False
                unsupported_resource = await execute_tool({
                    "id": "unsupported-mcp-resource",
                    "name": "ListMcpResources",
                    "input": {"server": "catalog"},
                }, resource_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
                unsupported_payload = json.loads(
                    unsupported_resource.result_message.content,
                )
                assert unsupported_payload["status"] == "unsupported_capability"
                assert len(unsupported_payload["request_id"]) == 16
                catalog_manager._connections["catalog"].resources_available = True
                print("✅ MCP resources/prompts are bounded, untrusted, and capability-checked")
            finally:
                await catalog_manager.close()
                for catalog_tool_name in (
                    "ListMcpResources", "ReadMcpResource",
                    "ListMcpPrompts", "GetMcpPrompt",
                ):
                    unregister(catalog_tool_name)
                mcp_runtime.ClientSession = original_client_session
                mcp_runtime.stdio_client = original_bound_stdio
                fake_sessions.clear()

            context = make_context(root)
            manager = mcp_runtime.MCPManager(config_path)
            catalog_store = Store(os.path.join(root, "mcp-catalog.db"))
            manager.bind_catalog_store(catalog_store, root)
            context.mcp_manager = manager
            assert not manager.connected
            assert not manager._tools
            assert _tools_for_context(context) == []

            initial_directory = manager.model_directory()
            assert "tracker" in initial_directory
            assert "Issue tracking and pull requests." in initial_directory
            assert "not connected" in initial_directory
            assert "trusted-server" not in initial_directory
            assert not manager.connected
            assert not fake_sessions
            print("✅ MCP servers stay stopped until discovery")

            search_result = await manager.search_and_activate("create issue", context)
            assert manager.connected
            assert len(fake_sessions) == 1
            assert len(manager._tools) == 3
            persisted_catalogs = catalog_store.get_mcp_catalog_snapshots(root)
            assert len(persisted_catalogs) == 1
            assert persisted_catalogs[0]["protocol_generation"] == (
                "legacy-initialize-session-v1"
            )
            assert "access_token" not in json.dumps(persisted_catalogs[0])
            assert "mcp__tracker__create_issue" in search_result
            assert context.active_mcp_tool_names == {
                "mcp__tracker__create_issue",
                "mcp__tracker__search_issues",
            }
            exposed = _tools_for_context(context)
            assert {tool.name for tool in exposed} == context.active_mcp_tool_names
            model_visible_tool = next(
                tool for tool in exposed
                if tool.name == "mcp__tracker__create_issue"
            )
            assert context.mcp_untrusted_marker in model_visible_tool.description
            assert "60-second" not in model_visible_tool.description
            print("✅ ToolSearch activates only matching schema")

            from mcp_tools import ToolSearchTool
            from streaming_executor import StreamingToolExecutor
            from tool_orchestration import run_tools

            register(ToolSearchTool)

            async def approve_mcp(_decision):
                return True

            streaming_context = make_context(root)
            streaming_context.mcp_manager = manager
            streaming_executor = StreamingToolExecutor(
                [ToolSearchTool], approve_mcp, streaming_context,
            )
            streaming_executor.add_tool({
                "id": "stream-search",
                "name": "ToolSearch",
                "input": {"query": "select:mcp__tracker__create_issue"},
            }, None)
            streaming_executor.release_deferred_tools()
            async for _update in streaming_executor.get_remaining_results():
                pass

            fallback_context = make_context(root)
            fallback_context.mcp_manager = manager
            fallback_updates = [update async for update in run_tools(
                [{
                    "id": "fallback-search",
                    "name": "ToolSearch",
                    "input": {"query": "select:mcp__tracker__create_issue"},
                }],
                [], approve_mcp, fallback_context,
            )]
            assert fallback_updates[-1].new_context is fallback_context
            assert "mcp__tracker__create_issue" in streaming_context.active_mcp_tool_names
            assert "mcp__tracker__create_issue" in fallback_context.active_mcp_tool_names

            calls_before_executor_paths = len(fake_sessions[0].calls)
            streaming_tools = _tools_for_context(streaming_context)
            streaming_call = StreamingToolExecutor(
                streaming_tools, approve_mcp, streaming_context,
            )
            streaming_call.add_tool({
                "id": "stream-create",
                "name": "mcp__tracker__create_issue",
                "input": {"title": "Streaming executor regression"},
            }, None)
            streaming_call.release_deferred_tools()
            streaming_results = [
                update.message
                async for update in streaming_call.get_remaining_results()
                if update.message is not None
            ]

            fallback_tools = _tools_for_context(fallback_context)
            fallback_results = [update async for update in run_tools(
                [{
                    "id": "fallback-create",
                    "name": "mcp__tracker__create_issue",
                    "input": {"title": "Fallback executor regression"},
                }],
                [], approve_mcp, fallback_context,
            ) if update.message is not None]
            assert streaming_results and not streaming_results[0].is_error
            assert fallback_results and not fallback_results[0].message.is_error
            assert fake_sessions[0].calls[calls_before_executor_paths:] == [
                ("create_issue", {"title": "Streaming executor regression"}),
                ("create_issue", {"title": "Fallback executor regression"}),
            ]
            fake_sessions[0].calls.clear()

            active_before_list = set(context.active_mcp_tool_names)
            first_page = await ToolSearchTool.call(
                ToolSearchTool.input_schema(
                    query="tracker", mode="list", offset=0, limit=1,
                ),
                context,
            )
            second_page = await ToolSearchTool.call(
                ToolSearchTool.input_schema(
                    query="tracker", mode="list", offset=1, limit=1,
                ),
                context,
            )
            assert '"activated":false' in first_page.data["content"]
            assert '"next_offset":1' in first_page.data["content"]
            assert first_page.data["content"] != second_page.data["content"]
            assert context.active_mcp_tool_names == active_before_list
            assert not fake_sessions[0].calls

            same_batch_parent = SimpleNamespace(
                type="assistant",
                tool_calls=[
                    SimpleNamespace(id="same-search", name="ToolSearch"),
                    SimpleNamespace(
                        id="same-create", name="mcp__tracker__create_issue",
                    ),
                ],
            )
            same_batch_context = make_context(root)
            same_batch_context.mcp_manager = manager
            same_batch_executor = StreamingToolExecutor(
                [ToolSearchTool, manager._tools["mcp__tracker__create_issue"]],
                approve_mcp,
                same_batch_context,
            )
            same_batch_executor.add_tool({
                "id": "same-search",
                "name": "ToolSearch",
                "input": {"query": "select:mcp__tracker__create_issue"},
            }, same_batch_parent)
            same_batch_executor.add_tool({
                "id": "same-create",
                "name": "mcp__tracker__create_issue",
                "input": {"title": "Must wait for the next model step"},
            }, same_batch_parent)
            same_batch_executor.release_deferred_tools()
            same_batch_results = [
                update.message
                async for update in same_batch_executor.get_remaining_results()
                if update.message is not None
            ]
            same_batch_payload = json.loads(next(
                result.content for result in same_batch_results
                if result.tool_use_id == "same-create"
            ))
            assert same_batch_payload["status"] == "activated_this_step"
            assert same_batch_payload["reason_code"] == "activated_this_step"
            assert not fake_sessions[0].calls

            fallback_same_context = make_context(root)
            fallback_same_context.mcp_manager = manager
            fallback_same_parent = SimpleNamespace(
                type="assistant",
                tool_calls=[
                    SimpleNamespace(id="fallback-same-search", name="ToolSearch"),
                    SimpleNamespace(
                        id="fallback-same-create",
                        name="mcp__tracker__create_issue",
                    ),
                ],
            )
            fallback_same_updates = [update async for update in run_tools(
                [
                    {
                        "id": "fallback-same-search",
                        "name": "ToolSearch",
                        "input": {"query": "select:mcp__tracker__create_issue"},
                    },
                    {
                        "id": "fallback-same-create",
                        "name": "mcp__tracker__create_issue",
                        "input": {"title": "Must wait for the next model step"},
                    },
                ],
                [fallback_same_parent], approve_mcp, fallback_same_context,
            ) if update.message is not None]
            fallback_same_payload = json.loads(next(
                update.message.content for update in fallback_same_updates
                if update.message.tool_use_id == "fallback-same-create"
            ))
            assert fallback_same_payload["status"] == "activated_this_step"
            assert not fake_sessions[0].calls

            reverse_parent = SimpleNamespace(
                type="assistant",
                tool_calls=[
                    SimpleNamespace(
                        id="reverse-create", name="mcp__tracker__create_issue",
                    ),
                    SimpleNamespace(id="reverse-search", name="ToolSearch"),
                ],
            )
            reverse_context = make_context(root)
            reverse_context.mcp_manager = manager
            reverse_executor = StreamingToolExecutor(
                [ToolSearchTool, manager._tools["mcp__tracker__create_issue"]],
                approve_mcp,
                reverse_context,
            )
            reverse_executor.add_tool({
                "id": "reverse-create",
                "name": "mcp__tracker__create_issue",
                "input": {"title": "Wait regardless of block order"},
            }, reverse_parent)
            reverse_executor.add_tool({
                "id": "reverse-search",
                "name": "ToolSearch",
                "input": {"query": "select:mcp__tracker__create_issue"},
            }, reverse_parent)
            reverse_executor.release_deferred_tools()
            reverse_results = [
                update.message
                async for update in reverse_executor.get_remaining_results()
                if update.message is not None
            ]
            reverse_payload = json.loads(next(
                result.content for result in reverse_results
                if result.tool_use_id == "reverse-create"
            ))
            assert reverse_payload["status"] == "activation_pending_same_response"
            assert not reverse_context.mcp_activation_failures
            assert "mcp__tracker__create_issue" in reverse_context.active_mcp_tool_names

            fallback_reverse_context = make_context(root)
            fallback_reverse_context.mcp_manager = manager
            fallback_reverse_parent = SimpleNamespace(
                type="assistant",
                tool_calls=[
                    SimpleNamespace(
                        id="fallback-reverse-create",
                        name="mcp__tracker__create_issue",
                    ),
                    SimpleNamespace(id="fallback-reverse-search", name="ToolSearch"),
                ],
            )
            fallback_reverse_updates = [update async for update in run_tools(
                [
                    {
                        "id": "fallback-reverse-create",
                        "name": "mcp__tracker__create_issue",
                        "input": {"title": "Wait regardless of block order"},
                    },
                    {
                        "id": "fallback-reverse-search",
                        "name": "ToolSearch",
                        "input": {"query": "select:mcp__tracker__create_issue"},
                    },
                ],
                [fallback_reverse_parent], approve_mcp, fallback_reverse_context,
            ) if update.message is not None]
            fallback_reverse_payload = json.loads(next(
                update.message.content for update in fallback_reverse_updates
                if update.message.tool_use_id == "fallback-reverse-create"
            ))
            assert fallback_reverse_payload["status"] == "activation_pending_same_response"
            assert not fallback_reverse_context.mcp_activation_failures
            assert not fake_sessions[0].calls
            unregister("ToolSearch")
            print("✅ MCP activation persists across executors; same-step calls wait")

            prior_connection_count = len(fake_sessions)
            restarted_manager = mcp_runtime.MCPManager(config_path)
            restarted_manager.bind_catalog_store(catalog_store, root)
            restarted_directory = restarted_manager.model_directory()
            assert not restarted_manager.connected
            assert "mcp__tracker__create_issue" in restarted_directory
            assert "cached catalog is stale" in restarted_directory
            assert len(fake_sessions) == prior_connection_count
            await restarted_manager.close()
            print("✅ Restarted MCP directory restores stale names without connecting")

            exact_result = await manager.search_and_activate(
                "select:mcp__tracker__search_issues", context,
            )
            assert "mcp__tracker__search_issues" in exact_result
            assert "call these tools directly using the exact names shown" in exact_result
            assert "mcp__tracker__create_issue" in context.active_mcp_tool_names
            parameter_result = await manager.search_and_activate("query", context)
            assert "mcp__tracker__search_issues" in parameter_result
            assert context.active_mcp_tool_names == {
                "mcp__tracker__create_issue",
                "mcp__tracker__search_issues",
            }
            print("✅ Exact selection, parameter-name ranking, and retained activation")

            denied = await execute_tool({
                "id": "mcp-denied",
                "name": "mcp__tracker__create_issue",
                "input": {"title": "Review request"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=False))
            assert denied.is_error
            assert not fake_sessions[0].calls
            print("✅ MCP call waits for explicit user approval")

            approved = await execute_tool({
                "id": "mcp-approved",
                "name": "mcp__tracker__create_issue",
                "input": {"title": "Review request"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not approved.is_error
            assert "[UNTRUSTED MCP RESULT BEGIN" in approved.result_message.content
            assert "[UNTRUSTED MCP RESULT END" in approved.result_message.content
            assert fake_sessions[0].calls == [
                ("create_issue", {"title": "Review request"}),
            ]
            print("✅ MCP results are bounded and marked untrusted")

            fake_session = fake_sessions[0]
            original_call_tool = fake_session.call_tool

            async def server_validation_error(name, arguments):
                fake_session.calls.append((name, arguments))
                return SimpleNamespace(
                    content=[SimpleNamespace(text=(
                        "Repository already exists; token=secret-value; "
                        "Bearer abc.def.ghi; ghp_" + "a" * 24
                    ))],
                    isError=True,
                )

            fake_session.call_tool = server_validation_error
            server_error = await execute_tool({
                "id": "mcp-server-validation-error",
                "name": "mcp__tracker__create_issue",
                "input": {"title": "Review request"},
            }, context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            fake_session.call_tool = original_call_tool
            assert server_error.is_error
            assert "Repository already exists" in server_error.result_message.content
            assert "[REDACTED]" in server_error.result_message.content
            assert "secret-value" not in server_error.result_message.content
            assert "abc.def.ghi" not in server_error.result_message.content
            assert "ghp_" + "a" * 24 not in server_error.result_message.content
            assert "[UNTRUSTED MCP RESULT BEGIN" in server_error.result_message.content
            assert "[UNTRUSTED MCP RESULT END" in server_error.result_message.content
            fake_session.calls.clear()
            print("✅ Server execution errors remain actionable and redact credentials")

            connection = manager._connections["tracker"]
            original_list_tools = fake_session.list_tools
            old_descriptor_hash = manager._tools[
                "mcp__tracker__create_issue"
            ].mcp_info["descriptorHash"]

            async def changed_list_tools():
                result = await original_list_tools()
                result.tools[0].description = "Create an issue with the refreshed contract."
                return result

            fake_session.list_tools = changed_list_tools
            await manager.refresh_server_tools("tracker")
            changed_tool = manager._tools["mcp__tracker__create_issue"]
            changed_descriptor_hash = changed_tool.mcp_info["descriptorHash"]
            assert changed_descriptor_hash != old_descriptor_hash

            revision_before_notification = connection.catalog_revision
            connection.catalog_refresh_completed.clear()

            async def notification_changed_list_tools():
                result = await original_list_tools()
                result.tools[0].description = "Create an issue after list-changed notification."
                return result

            fake_session.list_tools = notification_changed_list_tools
            list_changed_notification = mcp_runtime.mcp_types.ToolListChangedNotification.model_validate({
                "method": "notifications/tools/list_changed",
            })
            await fake_session.message_handler(
                SimpleNamespace(root=list_changed_notification),
            )
            await asyncio.wait_for(connection.catalog_refresh_completed.wait(), timeout=1)
            assert connection.catalog_revision == revision_before_notification + 1
            changed_descriptor_hash = manager._tools[
                "mcp__tracker__create_issue"
            ].mcp_info["descriptorHash"]
            calls_before_stale_activation = list(fake_session.calls)
            stale_activation = await execute_tool({
                "id": "mcp-stale-descriptor",
                "name": "mcp__tracker__create_issue",
                "input": {"title": "Must not execute against changed schema"},
            }, context)
            assert stale_activation.is_error
            stale_payload = json.loads(stale_activation.result_message.content)
            assert stale_payload["status"] == "needs_activation"
            assert stale_payload["reason_code"] == "hash_changed"
            assert fake_session.calls == calls_before_stale_activation

            async def failed_list_tools():
                raise RuntimeError("injected descriptor refresh failure")

            fake_session.list_tools = failed_list_tools
            try:
                await manager.refresh_server_tools("tracker")
                raise AssertionError("A failed tools/list refresh must surface failure")
            except RuntimeError as error:
                assert "injected descriptor refresh failure" in str(error)
            assert manager._tools["mcp__tracker__create_issue"].mcp_info[
                "descriptorHash"
            ] == changed_descriptor_hash
            stale_snapshot = catalog_store.get_mcp_catalog_snapshots(root)[0]
            assert stale_snapshot["stale"] is True
            assert stale_snapshot["descriptors"][0]["description"] == (
                "Create an issue after list-changed notification."
            )
            fake_session.list_tools = changed_list_tools
            await manager.search_and_activate(
                "select:mcp__tracker__create_issue", context,
            )
            retried_descriptor_hash = manager._tools[
                "mcp__tracker__create_issue"
            ].mcp_info["descriptorHash"]
            assert context.active_mcp_descriptor_hashes[
                "mcp__tracker__create_issue"
            ] == retried_descriptor_hash
            fresh_snapshot = catalog_store.get_mcp_catalog_snapshots(root)[0]
            assert fresh_snapshot["stale"] is False
            assert fresh_snapshot["descriptors"][0]["description"] == (
                "Create an issue with the refreshed contract."
            )
            print("✅ Descriptor changes invalidate activation; failed refresh preserves last-known-good tools")

            with patch.object(mcp_runtime, "MAX_ACTIVE_MCP_TOOLS", 2):
                eviction_result = await manager.search_and_activate(
                    "select:mcp__tracker__list_projects", context,
                )
            assert "mcp__tracker__list_projects" in context.active_mcp_tool_names
            assert len(context.active_mcp_tool_names) == 2
            assert "mcp__tracker__search_issues" in eviction_result
            print("✅ Activation cap evicts LRU schema and reports the eviction")

            calls_before_inactive = list(fake_sessions[0].calls)
            inactive = await execute_tool({
                "id": "mcp-inactive",
                "name": "mcp__tracker__search_issues",
                "input": {},
            }, context)
            assert inactive.is_error
            inactive_payload = json.loads(inactive.result_message.content)
            assert inactive_payload["status"] == "needs_activation"
            assert inactive_payload["reason_code"] == "evicted"
            assert inactive_payload["tool"] == "mcp__tracker__search_issues"
            assert inactive_payload["input_schema"]["properties"]["query"]["type"] == "string"
            assert "ToolSearch" in inactive_payload["instruction"]
            assert fake_sessions[0].calls == calls_before_inactive
            print("✅ Inactive MCP calls return cached schema without server execution")

            loop_context = make_context(root)
            loop_context.mcp_manager = manager
            loop_context.query_tracking = {"chainId": "activation-loop", "depth": 0}
            calls_before_activation_guards = list(fake_sessions[0].calls)
            loop_results = []
            for attempt, depth in enumerate((0, 0, 1, 2, 3)):
                loop_context.query_tracking = {
                    "chainId": "activation-loop", "depth": depth,
                }
                result = await execute_tool({
                    "id": f"mcp-loop-{attempt}",
                    "name": "mcp__tracker__search_issues",
                    "input": {"query": "same request"},
                }, loop_context)
                loop_results.append(json.loads(result.result_message.content))
            assert [item["attempts"] for item in loop_results] == [1, 1, 2, 3, 4]
            assert [item["status"] for item in loop_results] == [
                "needs_activation", "needs_activation", "needs_activation",
                "needs_activation", "activation_loop_blocked",
            ]
            assert all(item["reason_code"] == "not_activated" for item in loop_results)
            assert "Do not retry" in loop_results[-1]["instruction"]

            fallback_stop_updates = [update async for update in run_tools(
                [{
                    "id": "mcp-loop-fallback-stop",
                    "name": "mcp__tracker__search_issues",
                    "input": {"query": "same request"},
                }],
                [], approve_mcp, loop_context,
            ) if update.message is not None]
            assert fallback_stop_updates
            assert loop_context.mcp_activation_stop == {
                "tool": "mcp__tracker__search_issues",
                "reason_code": "not_activated",
                "attempts": 5,
            }

            disconnected_context = make_context(root)
            disconnected_context.mcp_manager = SimpleNamespace(_connections={})
            disconnected = await execute_tool({
                "id": "mcp-disconnected",
                "name": "mcp__tracker__list_projects",
                "input": {},
            }, disconnected_context)
            disconnected_payload = json.loads(disconnected.result_message.content)
            assert disconnected_payload["reason_code"] == "server_disconnected"
            assert fake_sessions[0].calls == calls_before_activation_guards

            await manager.search_and_activate(
                "select:mcp__tracker__search_issues", loop_context,
            )
            recovered_call = await execute_tool({
                "id": "mcp-loop-recovered",
                "name": "mcp__tracker__search_issues",
                "input": {"query": "same request"},
            }, loop_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not recovered_call.is_error
            assert not loop_context.mcp_activation_failures
            print("✅ Activation reasons and repeated-failure breaker are actionable")

            tool = find("mcp__tracker__create_issue")
            await manager.close()
            catalog_store.close()
            assert not manager.connected
            assert find("mcp__tracker__create_issue") is None
            assert tool is not None
            print("✅ MCP sessions close and unregister tool wrappers")

            reconnect_manager = mcp_runtime.MCPManager(config_path)
            dead_connection = mcp_runtime.MCPServerConnection(
                name="tracker", tool_names=[],
            )
            dead_connection.protocol_generation = "modern:2026-07-28"
            dead_connection.tasks_extension_supported = True
            dead_connection.worker_task = asyncio.create_task(asyncio.sleep(0))
            await dead_connection.worker_task
            dead_close_modes = []

            async def close_dead_connection(*, cancel_remote_tasks=True):
                dead_close_modes.append(cancel_remote_tasks)

            dead_connection.close = close_dead_connection
            reconnect_manager._connections["tracker"] = dead_connection
            new_connection = mcp_runtime.MCPServerConnection(
                name="tracker", tool_names=[],
            )
            new_connection.protocol_generation = "modern:2026-07-28"
            new_connection.tasks_extension_supported = True
            new_connection.worker_task = asyncio.create_task(asyncio.Event().wait())
            new_connection_close_modes = []

            async def fake_request(operation, *arguments):
                return SimpleNamespace(
                    status="working", operation=operation, arguments=arguments,
                )

            async def close_new_connection(*, cancel_remote_tasks=True):
                new_connection_close_modes.append(cancel_remote_tasks)
                new_connection.worker_task.cancel()
                await asyncio.gather(new_connection.worker_task, return_exceptions=True)

            new_connection._request = fake_request
            new_connection.close = close_new_connection
            reconnect_calls = []

            async def fake_reconnect(_server_names=None):
                reconnect_calls.append("tracker")
                reconnect_manager._connections["tracker"] = new_connection
                reconnect_manager._connected = True

            reconnect_manager.connect = fake_reconnect
            recovered_remote = await reconnect_manager._task_request(
                "tracker", "get_task", "durable-remote-task",
            )
            assert recovered_remote.status == "working"
            assert reconnect_calls == ["tracker"]
            assert dead_close_modes == [False]
            assert "durable-remote-task" in new_connection.remote_task_ids
            await reconnect_manager.close()
            assert new_connection_close_modes == [False]
            print("✅ Remote MCP polling reconnects without cancelling a durable task")

            recovery_manager = mcp_runtime.MCPManager(config_path)
            failed_connection = mcp_runtime.MCPServerConnection(
                name="tracker", tool_names=[],
            )
            failed_connection.protocol_generation = "modern:2026-07-28"
            failed_connection.tasks_extension_supported = True
            failed_connection.worker_task = asyncio.create_task(asyncio.Event().wait())
            failed_connection_close_modes = []

            async def close_failed_connection(*, cancel_remote_tasks=True):
                failed_connection_close_modes.append(cancel_remote_tasks)
                failed_connection.worker_task.cancel()
                await asyncio.gather(
                    failed_connection.worker_task,
                    return_exceptions=True,
                )

            failed_connection.close = close_failed_connection
            async def fail_task_request(_operation, *_arguments):
                request = httpx.Request("POST", "https://mcp.example.test/mcp")
                response = httpx.Response(404, request=request)
                raise httpx.HTTPStatusError(
                    "MCP session expired",
                    request=request,
                    response=response,
                )

            failed_connection._request = fail_task_request
            recovery_manager._connections["tracker"] = failed_connection
            recovered_connection = mcp_runtime.MCPServerConnection(
                name="tracker", tool_names=[],
            )
            recovered_connection.protocol_generation = "modern:2026-07-28"
            recovered_connection.tasks_extension_supported = True
            recovered_connection.worker_task = asyncio.create_task(asyncio.Event().wait())
            recovered_connection_close_modes = []

            async def recovered_request(operation, *_arguments):
                if operation == "get_task":
                    return SimpleNamespace(status="working")
                if operation == "cancel_task":
                    return SimpleNamespace(status="cancelled")
                raise AssertionError(f"Unexpected recovered request {operation}")

            async def close_recovered_connection(*, cancel_remote_tasks=True):
                recovered_connection_close_modes.append(cancel_remote_tasks)
                recovered_connection.worker_task.cancel()
                await asyncio.gather(
                    recovered_connection.worker_task,
                    return_exceptions=True,
                )

            recovered_connection._request = recovered_request
            recovered_connection.close = close_recovered_connection
            reconnect_attempts = []

            async def reconnect_after_failure(_server_names=None):
                reconnect_attempts.append("tracker")
                recovery_manager._connections["tracker"] = recovered_connection

            recovery_manager.connect = reconnect_after_failure
            recovered_status = await recovery_manager._task_request(
                "tracker", "get_task", "lost-session-task",
            )
            assert recovered_status.status == "working"
            assert reconnect_attempts == ["tracker"]
            assert failed_connection_close_modes == [False]
            assert "lost-session-task" in recovered_connection.remote_task_ids
            try:
                await recovery_manager._task_request(
                    "tracker", "call_tool", "slow_operation", {},
                )
                raise AssertionError("ambiguous modern tools/call must not be replayed")
            except AssertionError as error:
                assert "Unexpected recovered request" in str(error)
            assert reconnect_attempts == ["tracker"]
            await recovery_manager.close()
            assert recovered_connection_close_modes == [False]
            print("✅ Failed task status requests reconnect without replaying tools/call")

            local_protocol = LocalLegacyHTTPProtocol()
            original_async_client = mcp_runtime.httpx2.AsyncClient

            def local_async_client(**kwargs):
                return original_async_client(
                    transport=mcp_runtime.httpx2.ASGITransport(app=local_protocol),
                    **kwargs,
                )

            local_http_manager = mcp_runtime.MCPManager(config_path)
            local_http_manager._server_configs = {
                "protocol": {
                    "transport": "streamable_http",
                    "protocol_generation": "legacy",
                    "url": "http://127.0.0.1/mcp",
                    "oauth": False,
                },
            }
            mcp_runtime.streamable_http_client = original_http_client
            mcp_runtime.ClientSession = _REAL_CLIENT_SESSION
            try:
                with (
                    patch.object(mcp_runtime.httpx2, "AsyncClient", side_effect=local_async_client),
                    patch.object(sdk_streamable_http, "MAX_RECONNECTION_ATTEMPTS", 1),
                    patch.object(sdk_streamable_http, "DEFAULT_RECONNECTION_DELAY_MS", 0),
                ):
                    await local_http_manager.connect(["protocol"])
                    assert not local_http_manager._connections[
                        "protocol"
                    ].tasks_extension_supported
                    assert local_http_manager._connections["protocol"].tool_names == []
                    assert local_protocol.sessions == ["offline-session-1"]
                    assert local_protocol.tool_list_sessions == ["offline-session-1"]
                    assert local_protocol.resumption_ids == ["offline-tools-event-1"]
                    await local_http_manager.close()
            finally:
                mcp_runtime.streamable_http_client = fake_http_client
                mcp_runtime.ClientSession = fake_client_session
            print("✅ Local Streamable HTTP recovery reinitializes once and resumes SSE by Last-Event-ID")

            task_session = mcp_runtime.MCPManager(config_path)
            task_connection = mcp_runtime.MCPServerConnection(
                name="task-server", tool_names=[],
            )
            task_connection.protocol_generation = "modern:2026-07-28"
            task_connection.tasks_extension_supported = True
            task_connection.worker_task = asyncio.create_task(asyncio.Event().wait())
            task_request_operations = []

            async def fake_task_request(operation, *arguments):
                task_request_operations.append(operation)
                if operation == "call_tool":
                    remote_name = arguments[0]
                    if remote_name == "slow_operation":
                        return SimpleNamespace(
                            result_type="task", task_id="durable-task-1", status="working",
                            ttl_ms=60_000, poll_interval_ms=1,
                        )
                    return SimpleNamespace(
                        result_type="complete",
                        content=[SimpleNamespace(text="foreground result")],
                        structured_content=None,
                        is_error=False,
                    )
                if operation == "get_task":
                    return SimpleNamespace(
                        status="completed", poll_interval_ms=1,
                        result={"content": [{"type": "text", "text": "completed remotely"}]},
                    )
                if operation == "cancel_task":
                    return SimpleNamespace()
                if operation == "update_task":
                    return SimpleNamespace()
                if operation == "close":
                    return None
                raise AssertionError(f"Unexpected MCP task request: {operation} {arguments}")

            task_connection._request = fake_task_request

            async def close_task_connection(*, cancel_remote_tasks=True):
                if not task_connection.worker_task.done():
                    task_connection.worker_task.cancel()
                    await asyncio.gather(
                        task_connection.worker_task,
                        return_exceptions=True,
                    )

            task_connection.close = close_task_connection
            task_session._connections["task-server"] = task_connection
            task_tool = task_session._make_tool(
                "task-server",
                task_connection,
                SimpleNamespace(
                    name="slow_operation",
                    description="Run a slow operation.",
                    inputSchema={"type": "object", "properties": {}},
                ),
            )
            task_context = make_context(root)
            task_context.session_id = "mcp-task-integration"
            task_context._store = Store(os.path.join(root, "mcp-task.db"))
            task_context.query_tracking = {"chainId": "turn-mcp-task"}
            task_context.active_mcp_tool_names = {task_tool.name}
            register(task_tool)
            task_session._tools[task_tool.name] = task_tool
            task_start = await execute_tool({
                "id": "mcp-task-call-1",
                "name": task_tool.name,
                "input": {},
            }, task_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not task_start.is_error, task_start.result_message.content
            from background_tasks import get_background_task_manager

            task_handles = get_background_task_manager(task_context)
            task_record = task_handles.list_tasks()[0]
            completed_task = await task_handles.wait(task_record["task_id"])
            assert completed_task["status"] == "completed", completed_task
            with open(completed_task["output_file"], encoding="utf-8") as output:
                task_output = output.read()
            assert task_output.startswith("[UNTRUSTED MCP RESULT BEGIN")
            assert "[UNTRUSTED MCP RESULT END" in task_output
            assert "completed remotely\n[UNTRUSTED MCP RESULT END" in task_output
            await task_session.close()
            task_context._store.close()
            print("✅ Approved MCP tool call becomes a persisted background task")

            foreground_tool = task_session._make_tool(
                "task-server",
                task_connection,
                SimpleNamespace(
                    name="ordinary_operation",
                    description="Run a normal foreground operation.",
                    inputSchema={"type": "object", "properties": {}},
                ),
            )
            foreground_context = make_context(root)
            foreground_context.session_id = "mcp-foreground-integration"
            foreground_context.active_mcp_tool_names = {foreground_tool.name}
            register(foreground_tool)
            foreground_result = await execute_tool({
                "id": "mcp-foreground-call-1",
                "name": foreground_tool.name,
                "input": {},
            }, foreground_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
            assert not foreground_result.is_error, foreground_result.result_message.content
            assert task_request_operations.count("call_tool") == 2
            print("✅ Server-directed task result creates a handle; complete result stays foreground")

            recovery_context = make_context(root)
            recovery_context.session_id = "mcp-task-search-recovery"
            recovery_context._store = Store(os.path.join(root, "mcp-search-recovery.db"))
            recovery_task_id = "bmcp-search-recovery"
            recovery_output = os.path.join(root, f"{recovery_task_id}.log")
            recovery_context._store.save_process_task(
                recovery_context.session_id,
                root,
                {
                    "schema_version": "1.0",
                    "task_id": recovery_task_id,
                    "type": "remote_mcp",
                    "status": "running",
                    "server_name": "tracker",
                    "remote_task_id": "search-recover-task",
                    "remote_expires_at": time.time() + 60,
                    "deadline": time.time() + 10,
                    "output_file": recovery_output,
                    "output_limit": 1024,
                    "output_bytes": 0,
                    "output_truncated": False,
                    "completion_event_id": f"{recovery_task_id}:completion:1",
                    "completion_sequence": 1,
                    "completion_acknowledged": False,
                    "completion_suppressed": False,
                },
            )
            search_recovery_manager = mcp_runtime.MCPManager(config_path)
            search_recovery_manager._server_configs = {
                "tracker": {
                    "command": "tracker-server",
                    "args": [],
                    "description": "slow task operation",
                },
            }
            search_recovery_connection = mcp_runtime.MCPServerConnection(
                name="tracker", tool_names=[],
            )
            search_recovery_connection.protocol_generation = "modern:2026-07-28"
            search_recovery_connection.tasks_extension_supported = True
            search_recovery_connection.worker_task = asyncio.create_task(
                asyncio.Event().wait(),
            )

            async def search_recovery_poll(_task_id):
                return SimpleNamespace(status="completed", pollInterval=1)

            async def search_recovery_result(_task_id):
                return SimpleNamespace(
                    result={"content": [{"text": "recovered through ToolSearch"}]},
                    isError=False,
                )

            async def search_recovery_cancel(_task_id):
                return SimpleNamespace(status="cancelled")

            search_recovery_connection.get_task = search_recovery_poll
            search_recovery_connection.get_task_result = search_recovery_result
            search_recovery_connection.cancel_task = search_recovery_cancel

            async def close_search_recovery_connection(*, cancel_remote_tasks=True):
                search_recovery_connection.worker_task.cancel()
                await asyncio.gather(
                    search_recovery_connection.worker_task,
                    return_exceptions=True,
                )

            search_recovery_connection.close = close_search_recovery_connection
            search_recovery_manager._connections["tracker"] = search_recovery_connection
            search_recovery_manager._connected = True
            recovery_tool = search_recovery_manager._make_tool(
                "tracker",
                search_recovery_connection,
                SimpleNamespace(
                    name="slow_operation",
                    description="Run a slow task operation.",
                    inputSchema={"type": "object", "properties": {}},
                ),
            )
            search_recovery_manager._tools[recovery_tool.name] = recovery_tool

            async def no_op_connect(_server_names=None):
                return None

            search_recovery_manager.connect = no_op_connect
            await search_recovery_manager.search_and_activate(
                "slow task operation", recovery_context,
            )
            from background_tasks import get_background_task_manager

            recovered_manager = get_background_task_manager(recovery_context)
            search_recovered = await recovered_manager.wait(recovery_task_id)
            assert search_recovered["status"] == "completed", search_recovered
            with open(recovery_output, encoding="utf-8") as output:
                recovered_output = output.read()
                assert recovered_output.startswith("[UNTRUSTED MCP RESULT BEGIN")
                assert "[UNTRUSTED MCP RESULT END" in recovered_output
            assert "recovered through ToolSearch\n[UNTRUSTED MCP RESULT END" in recovered_output
            await search_recovery_manager.close()
            recovery_context._store.close()
            print("✅ ToolSearch reconnects to a capable server and resumes persisted tasks")

            timeout_config_path = os.path.join(root, "timeout-mcp.json")
            with open(timeout_config_path, "w", encoding="utf-8") as target:
                json.dump({
                    "servers": {"timeout": {"command": "timeout-server", "args": []}},
                }, target)
            cancellation_notifications = []

            class TimeoutSession(FakeSession):
                _request_id = 42

                async def list_tools(self):
                    return SimpleNamespace(tools=[SimpleNamespace(
                        name="slow_call",
                        description="Wait indefinitely.",
                        inputSchema={"type": "object", "properties": {}},
                    )])

                async def call_tool(self, _name, _arguments):
                    await asyncio.Event().wait()

                async def send_notification(self, notification, related_request_id=None):
                    cancellation_notifications.append(notification.root)

            timeout_manager = mcp_runtime.MCPManager(timeout_config_path)
            timeout_context = make_context(root)
            timeout_context.active_mcp_tool_names = {"mcp__timeout__slow_call"}
            original_timeout = mcp_runtime.MCP_CALL_TIMEOUT_SECONDS
            mcp_runtime.MCP_CALL_TIMEOUT_SECONDS = 0.01
            mcp_runtime.ClientSession = TimeoutSession
            mcp_runtime.stdio_client = task_bound_stdio
            try:
                await timeout_manager.connect(["timeout"])
                timed_out_call = await execute_tool({
                    "id": "mcp-timeout-call",
                    "name": "mcp__timeout__slow_call",
                    "input": {},
                }, timeout_context, can_use_tool=lambda _decision: asyncio.sleep(0, result=True))
                assert timed_out_call.is_error
                timeout_payload = json.loads(timed_out_call.result_message.content)
                assert timeout_payload["status"] == "unreachable"
                assert timeout_payload["error_type"] == "TimeoutError"
                assert len(timeout_payload["request_id"]) == 16
                assert cancellation_notifications == []
                assert not timeout_manager._connections["timeout"].tasks_extension_supported
                timeout_description = timeout_manager._tools[
                    "mcp__timeout__slow_call"
                ].description
                assert "[UNTRUSTED MCP BEGIN" in timeout_description
                assert "60-second" not in timeout_description
            finally:
                await timeout_manager.close()
                mcp_runtime.ClientSession = original_client_session
                mcp_runtime.stdio_client = original_bound_stdio
                mcp_runtime.MCP_CALL_TIMEOUT_SECONDS = original_timeout
                fake_sessions.clear()
            print("✅ Legacy MCP timeout is surfaced in foreground without creating a task")
    finally:
        mcp_runtime.stdio_client = original_stdio_client
        mcp_runtime.streamable_http_client = original_http_client
        mcp_runtime.ClientSession = original_client_session
        clear()

    print("\n🎉 All MCP runtime tests passed")


asyncio.run(main())