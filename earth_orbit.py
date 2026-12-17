import asyncio
import json
from typing import Any, Dict, List, Optional

import httpx
from textual.app import App, ComposeResult
from textual.containers import Horizontal, Vertical
from textual.widgets import (
    Button, Checkbox, Collapsible, Footer, Header, Input, Label, 
    ListItem, ListView, RichLog, TextArea
)
from textual import on
from rich.text import Text

# --- Your Exact OpenCode Server Config ---
BASE_URL = "http://127.0.0.1:4096"
AUTH = ("opencode", "demo-password-463b12ee996d2a5c")

# ============================================================
# --- 2.x API Client ---
# ============================================================
class OpenCodeClient:
    def __init__(self):
        self.client = httpx.AsyncClient(base_url=BASE_URL, auth=AUTH, timeout=180.0)

    async def close(self):
        await self.client.aclose()

    async def _request(self, method: str, path: str, **kwargs) -> Any:
        resp = await self.client.request(method, path, **kwargs)
        if not resp.is_success:
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        if not resp.content:
            return None
        try:
            data = resp.json()
            if isinstance(data, dict) and "data" in data:
                return data["data"]
            return data
        except json.JSONDecodeError:
            raise RuntimeError(f"Invalid JSON response: {resp.text[:200]}")

    # --- Sessions ---
    async def list_sessions(self):
        return await self._request("GET", "/api/session") or []

    async def create_session(self, title: Optional[str] = None):
        body = {"title": title} if title else {}
        return await self._request("POST", "/api/session", json=body)

    async def switch_model(self, sid: str, provider_id: str, model_id: str):
        body = {"model": {"providerID": provider_id, "id": model_id}}
        return await self._request("POST", f"/api/session/{sid}/model", json=body)

    async def send_prompt(self, sid: str, text: str, system: Optional[str] = None, tools: Optional[Dict] = None):
        body = {"text": text}
        if system:
            body["system"] = system
        if tools:
            body["tools"] = tools
        return await self._request("POST", f"/api/session/{sid}/prompt", json=body)

    async def wait_for_completion(self, sid: str):
        try:
            return await self._request("POST", f"/api/session/{sid}/wait")
        except RuntimeError:
            return await self._request("POST", f"/api/experimental/session/{sid}/wait")

    async def get_latest_message(self, sid: str):
        return await self._request("GET", f"/api/session/{sid}/message?type=assistant&limit=1") or []

    async def get_pending_permissions(self, sid: str):
        return await self._request("GET", f"/api/session/{sid}/permission") or []

    async def reply_permission(self, sid: str, req_id: str, reply: str = "once"):
        return await self._request("POST", f"/api/session/{sid}/permission/{req_id}/reply", json={"reply": reply})

    # --- Meta ---
    async def get_models(self):
        return await self._request("GET", "/api/model") or []

    async def get_agents(self):
        return await self._request("GET", "/api/agent") or []

# ============================================================
# --- TUI App ---
# ============================================================
class OpenCodeTUI(App):
    CSS = """
    Screen { layout: vertical; }
    #main { height: 1fr; }
    #session-list { width: 30; border: solid $primary; }
    #right-panel { layout: vertical; }
    #message-panel { height: 1fr; border: solid $secondary; }
    #input-area { height: 5; layout: horizontal; }
    #controls { height: 3; layout: horizontal; }
    .tool-checkboxes { height: 3; margin-top: 1; }
    .tool-checkboxes Checkbox { margin-right: 2; }
    #sys-prompt { height: 5; margin-bottom: 1; }
    """

    BINDINGS = [
        ("q", "quit", "Quit"),
        ("n", "new_session", "New Session"),
        ("r", "refresh_sessions", "Refresh"),
        ("m", "switch_model", "Model"),
        ("a", "switch_agent", "Agent"),
    ]

    def __init__(self):
        super().__init__()
        self.api = OpenCodeClient()
        self.current_session: Optional[Dict] = None
        self.current_model: Optional[Dict] = None
        self.current_agent: Optional[str] = None
        self.sessions: List[Dict] = []
        self.available_models: List[Dict] = []
        self.available_agents: List[str] = []

    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        with Horizontal(id="main"):
            with Vertical(id="session-list"):
                yield Label("Sessions", classes="section-title")
                self.session_list_view = ListView()
                yield self.session_list_view
                
            with Vertical(id="right-panel"):
                # --- ADVANCED SETTINGS PANEL ---
                with Collapsible(title="⚙️ Advanced Settings (System Prompt & Tools)", collapsed=True):
                    yield TextArea(id="sys-prompt", placeholder="Enter custom system prompt here (e.g. 'You are a ruthless code reviewer...')")
                    with Horizontal(classes="tool-checkboxes"):
                        yield Checkbox("bash", id="tool-bash", value=True)
                        yield Checkbox("read", id="tool-read", value=True)
                        yield Checkbox("edit", id="tool-edit", value=True)
                        yield Checkbox("webfetch", id="tool-webfetch", value=True)
                        yield Checkbox("grep", id="tool-grep", value=True)
                
                with Vertical(id="message-panel"):
                    self.rich_log = RichLog(highlight=True, markup=True)
                    yield self.rich_log

        with Horizontal(id="controls"):
            yield Button("New Session", id="btn-new", variant="primary")
            yield Button("Refresh", id="btn-refresh")
            yield Button("Models", id="btn-models")
            yield Button("Agents", id="btn-agents")
        with Horizontal(id="input-area"):
            self.prompt_input = Input(placeholder="Type your message…", id="prompt-input")
            yield self.prompt_input
            yield Button("Send", id="btn-send", variant="success")
        yield Footer()

    async def on_mount(self):
        self.title = "OpenCode TUI (2.x)"
        self.sub_title = BASE_URL
        await self.refresh_sessions()
        await self.load_meta()

    async def refresh_sessions(self):
        try:
            self.sessions = await self.api.list_sessions()
        except Exception as e:
            self.sessions = []
            self.rich_log.write(Text(f"Failed to load sessions: {e}", style="red"))
        self.render_session_list()

    def render_session_list(self):
        self.session_list_view.clear()
        for s in self.sessions:
            if not isinstance(s, dict):
                continue
            title = s.get("title", s.get("id", "untitled"))
            item = ListItem(Label(Text(title, style="bold")))
            item.session_id = s.get("id")
            self.session_list_view.append(item)
            
        if self.sessions:
            self.session_list_view.index = 0
            self.current_session = self.sessions[0]

    async def load_meta(self):
        try:
            models = await self.api.get_models()
            self.available_models = [
                {"providerID": m.get("providerID", "opencode"), "modelID": m.get("id"), "label": m.get("id")}
                for m in models if isinstance(m, dict) and m.get("id")
            ]
            if self.available_models:
                self.current_model = self.available_models[0]
        except Exception as e:
            self.rich_log.write(Text(f"Failed to load models: {e}", style="yellow"))

        try:
            agents = await self.api.get_agents()
            self.available_agents = [a.get("id") for a in agents if isinstance(a, dict) and a.get("id")]
            if self.available_agents:
                self.current_agent = self.available_agents[0]
        except Exception:
            pass

    @on(ListView.Selected)
    async def on_session_selected(self, event: ListView.Selected):
        sid = getattr(event.item, "session_id", None)
        if not sid: return
        self.current_session = next((s for s in self.sessions if s.get("id") == sid), None)
        self.rich_log.clear()
        self.rich_log.write(Text(f"── Session {sid} ──", style="bold cyan"))

    async def action_new_session(self):
        try:
            session = await self.api.create_session(title="TUI Session")
            self.sessions.append(session)
            self.render_session_list()
            self.current_session = session
            self.rich_log.clear()
            self.rich_log.write(Text("New session created.", style="green"))
        except Exception as e:
            self.rich_log.write(Text(f"Failed to create session: {e}", style="red"))

    async def action_refresh_sessions(self):
        await self.refresh_sessions()

    async def action_switch_model(self):
        if not self.available_models: return
        idx = (self.available_models.index(self.current_model) + 1) % len(self.available_models) if self.current_model in self.available_models else 0
        self.current_model = self.available_models[idx]
        self.rich_log.write(Text(f"Model → {self.current_model['label']}", style="cyan"))

    async def action_switch_agent(self):
        if not self.available_agents: return
        idx = (self.available_agents.index(self.current_agent) + 1) % len(self.available_agents) if self.current_agent in self.available_agents else 0
        self.current_agent = self.available_agents[idx]
        self.rich_log.write(Text(f"Agent → {self.current_agent}", style="cyan"))

    @on(Button.Pressed, "#btn-new")
    async def btn_new(self): await self.action_new_session()

    @on(Button.Pressed, "#btn-refresh")
    async def btn_refresh(self): await self.action_refresh_sessions()

    @on(Button.Pressed, "#btn-models")
    async def btn_models(self): await self.action_switch_model()

    @on(Button.Pressed, "#btn-agents")
    async def btn_agents(self): await self.action_switch_agent()

    @on(Input.Submitted, "#prompt-input")
    async def send_from_input(self): await self.send_current_message()

    @on(Button.Pressed, "#btn-send")
    async def send_from_button(self): await self.send_current_message()

    async def send_current_message(self):
        if not self.current_session:
            self.rich_log.write(Text("No active session. Click 'New Session' first.", style="red"))
            return
        
        text = self.prompt_input.value.strip()
        if not text: return
        
        self.prompt_input.value = ""
        sid = self.current_session["id"]
        self.rich_log.write(Text(f"You: {text}", style="blue"))
        self.rich_log.write(Text("Thinking...", style="dim italic"))

        # 1. Read Custom System Prompt
        sys_prompt = self.query_one("#sys-prompt", TextArea).text.strip()

        # 2. Read Tool Permissions from the checkboxes
        tools = {}
        for tool in ["bash", "read", "edit", "webfetch", "grep"]:
            cb = self.query_one(f"#tool-{tool}", Checkbox)
            if cb.value:
                tools[tool] = True

        try:
            # 3. Switch model if selected
            if self.current_model:
                await self.api.switch_model(sid, self.current_model["providerID"], self.current_model["modelID"])
            
            # 4. Send prompt with System Prompt and Tools
            await self.api.send_prompt(
                sid, 
                text, 
                system=sys_prompt if sys_prompt else None, 
                tools=tools if tools else None
            )
            
            # 5. Auto-approve permissions
            perms = await self.api.get_pending_permissions(sid)
            for p in perms:
                if isinstance(p, dict) and p.get("id"):
                    await self.api.reply_permission(sid, p["id"], "once")
            
            # 6. Wait for completion
            await self.api.wait_for_completion(sid)
            
            # 7. Fetch and display response
            messages = await self.api.get_latest_message(sid)
            
            if messages:
                latest = messages[0]
                for part in latest.get("content", []):
                    if part.get("type") == "text":
                        self.rich_log.write(Text(part.get("text", ""), style="green"))
                    elif part.get("type") == "tool":
                        self.rich_log.write(Text(f"  🔧 {part.get('name')}", style="dim"))
            else:
                self.rich_log.write(Text("(No response returned from agent)", style="yellow"))

        except Exception as e:
            self.rich_log.write(Text(f"Error: {e}", style="red"))

if __name__ == "__main__":
    app = OpenCodeTUI()
    app.run()