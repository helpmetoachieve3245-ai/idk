"""Textual views for the independent UI-kit features."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from typing import Any, Callable, Iterable, Optional

from rich.text import Text
from textual import on
from textual.app import ComposeResult
from textual.binding import Binding
from textual.command import DiscoveryHit, Hit, Hits, Provider
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.message import Message
from textual.screen import ModalScreen
from textual.widgets import Input, Label, OptionList, Static, Tree
from textual.widgets.option_list import Option

from ui_core import (
    DiffUnavailable, FileDiff, collect_working_tree_diff, render_diff_lines,
)


_STATUS_GLYPH = {
    "modified": ("M", "yellow"), "added": ("A", "green"),
    "deleted": ("D", "red"), "untracked": ("?", "cyan"),
    "binary": ("B", "dim"),
}
_DIFF_STYLE = {"add": "green", "del": "red", "hunk": "cyan", "meta": "dim", "ctx": ""}


class DiffScreen(ModalScreen[Optional[tuple[str, str]]]):
    """Browse safe working-tree diffs; return the selected path when asked."""

    DEFAULT_CSS = """
    DiffScreen { align: center middle; background: $background 60%; }
    #diff-dialog { width: 96%; height: 92%; padding: 1 2; border: thick $primary; background: $surface; }
    #diff-title { text-style: bold; margin-bottom: 1; }
    #diff-body { height: 1fr; }
    #diff-files { width: 42; border: round $primary-darken-2; }
    #diff-view { width: 1fr; border: round $primary-darken-2; padding: 0 1; }
    #diff-hint { color: $text-muted; margin-top: 1; }
    """
    BINDINGS = [
        Binding("escape", "close", "Close", show=False),
        Binding("r", "refresh", "Refresh"),
        Binding("a", "ask", "Ask about file"),
    ]

    def __init__(self, root: str, base: str = "HEAD") -> None:
        super().__init__()
        self.root = root
        self.base = base
        self._files: dict[str, FileDiff] = {}

    def compose(self) -> ComposeResult:
        with Vertical(id="diff-dialog"):
            yield Label("CHANGES", id="diff-title")
            with Horizontal(id="diff-body"):
                yield OptionList(id="diff-files")
                with VerticalScroll(id="diff-view"):
                    yield Static("Loading…", id="diff-text")
            yield Static("Up/Down choose · a ask about file · r refresh · Esc close", id="diff-hint")

    def on_mount(self) -> None:
        self.run_worker(self._load(), exclusive=True, exit_on_error=False)

    def action_refresh(self) -> None:
        self.run_worker(self._load(), exclusive=True, exit_on_error=False)

    def action_ask(self) -> None:
        listing = self.query_one("#diff-files", OptionList)
        if listing.highlighted is None:
            return
        option = listing.get_option_at_index(listing.highlighted)
        if option.id:
            self.dismiss(("ask", str(option.id)))

    def action_close(self) -> None:
        self.dismiss(None)

    async def _load(self) -> None:
        title = self.query_one("#diff-title", Label)
        listing = self.query_one("#diff-files", OptionList)
        view = self.query_one("#diff-text", Static)
        try:
            files = await asyncio.to_thread(collect_working_tree_diff, self.root, self.base)
        except DiffUnavailable as error:
            title.update(f"CHANGES — unavailable ({error})")
            view.update("")
            return
        self._files = {item.path: item for item in files}
        listing.clear_options()
        added = sum(item.added for item in files)
        removed = sum(item.removed for item in files)
        title.update(f"CHANGES — {len(files)} file(s)  +{added} -{removed}")
        if not files:
            listing.add_options([Option(Text("No changes.", style="dim"), disabled=True)])
            view.update("")
            return
        options = []
        for item in files:
            glyph, style = _STATUS_GLYPH.get(item.status, ("M", ""))
            label = Text()
            label.append(f"{glyph} ", style=style)
            label.append(item.path)
            label.append(f"  +{item.added} -{item.removed}", style="dim")
            options.append(Option(label, id=item.path))
        listing.add_options(options)
        listing.highlighted = 0
        self._show(files[0].path)

    def _show(self, path: str) -> None:
        record = self._files.get(path)
        if record is None:
            return
        text = Text()
        for kind, line in render_diff_lines(record.patch[:200_000]):
            text.append(line + "\n", style=_DIFF_STYLE[kind])
        self.query_one("#diff-text", Static).update(text)

    @on(OptionList.OptionHighlighted, "#diff-files")
    def on_option_list_option_highlighted(self, event: OptionList.OptionHighlighted) -> None:
        if event.option.id:
            self._show(str(event.option.id))


@dataclass
class DagNode:
    node_id: str
    label: str
    status: str = "pending"
    needs: tuple[str, ...] = ()
    model: str = ""
    tokens: int = 0
    duration_ms: Optional[int] = None


_DAG_GLYPH = {
    "pending": ("◌", "dim"), "running": ("●", "yellow"),
    "succeeded": ("✓", "green"), "failed": ("✗", "bold red"),
    "blocked": ("⏸", "magenta"), "cancelled": ("⊘", "dim red"),
    "needs_escalation": ("!", "yellow"), "contract_change_request": ("!", "yellow"),
}


class DagTreeView(Tree[str]):
    """Task DAG labels with live lifecycle status and timing."""

    def __init__(self, title: str = "Task run", **kwargs: Any) -> None:
        super().__init__(title, **kwargs)
        self._dag_nodes: dict[str, DagNode] = {}
        self._tree_nodes: dict[str, Any] = {}

    @staticmethod
    def _depths(nodes: list[DagNode]) -> dict[str, int]:
        by_id = {node.node_id: node for node in nodes}
        cache: dict[str, int] = {}

        def depth(node_id: str, seen: frozenset[str] = frozenset()) -> int:
            if node_id in cache:
                return cache[node_id]
            node = by_id.get(node_id)
            if node is None or node_id in seen or not node.needs:
                cache[node_id] = 0
            else:
                cache[node_id] = 1 + max(depth(dep, seen | {node_id}) for dep in node.needs)
            return cache[node_id]

        return {node.node_id: depth(node.node_id) for node in nodes}

    @staticmethod
    def _label(node: DagNode, depth: int) -> Text:
        glyph, style = _DAG_GLYPH.get(node.status, ("?", ""))
        text = Text("  " * depth)
        text.append(f"{glyph} ", style=style)
        text.append(node.label, style="bold" if node.status == "running" else "")
        metadata = []
        if node.needs:
            metadata.append("needs " + ", ".join(node.needs))
        if node.model:
            metadata.append(node.model.split("/")[-1])
        if node.tokens:
            metadata.append(f"{node.tokens:,} tok")
        if node.duration_ms is not None:
            metadata.append(f"{node.duration_ms / 1000:.1f}s")
        if metadata:
            text.append("  " + " · ".join(metadata), style="dim")
        return text

    def set_nodes(self, nodes: list[DagNode]) -> None:
        self.clear()
        self._dag_nodes = {node.node_id: node for node in nodes}
        self._tree_nodes = {}
        depths = self._depths(nodes)
        for node in sorted(nodes, key=lambda item: depths[item.node_id]):
            self._tree_nodes[node.node_id] = self.root.add_leaf(
                self._label(node, depths[node.node_id]), data=node.node_id,
            )
        self.root.expand()

    def update_node(self, node_id: str, **changes: Any) -> None:
        node = self._dag_nodes.get(node_id)
        tree_node = self._tree_nodes.get(node_id)
        if node is None or tree_node is None:
            return
        node = replace(node, **changes)
        self._dag_nodes[node_id] = node
        depth = self._depths(list(self._dag_nodes.values()))[node_id]
        tree_node.set_label(self._label(node, depth))


@dataclass
class TranscriptEntry:
    role: str
    text: str
    ts: str = ""
    model: str = ""


class TranscriptScreen(ModalScreen[None]):
    """Search and navigate stored conversation messages."""

    DEFAULT_CSS = """
    TranscriptScreen { align: center middle; background: $background 60%; }
    #tr-dialog { width: 96%; height: 92%; padding: 1 2; border: thick $primary; background: $surface; }
    #tr-search { display: none; margin-bottom: 1; }
    #tr-scroll { height: 1fr; }
    .tr-user { margin-top: 1; border-left: thick #d97757; padding-left: 1; background: $boost; }
    .tr-assistant { margin-top: 1; }
    .tr-tool, .tr-system { margin-top: 1; color: $text-muted; }
    #tr-hint { color: $text-muted; }
    """

    BINDINGS = [
        Binding("escape", "close", "Close", show=False),
        Binding("slash", "search", "Search", show=False),
        Binding("left_curly_bracket", "jump(-1)", "Previous prompt", show=False),
        Binding("right_curly_bracket", "jump(1)", "Next prompt", show=False),
        Binding("c", "copy", "Copy", show=False),
    ]

    def __init__(self, entries: list[TranscriptEntry]) -> None:
        super().__init__()
        self.entries = entries
        self._prompt_widgets: list[Static] = []
        self._jump_at = -1

    def compose(self) -> ComposeResult:
        with Vertical(id="tr-dialog"):
            yield Input(placeholder="Search transcript…", id="tr-search")
            with VerticalScroll(id="tr-scroll"):
                pass
            yield Static("/ search · { } prompt navigation · c copy · Esc close", id="tr-hint")

    async def on_mount(self) -> None:
        await self._render_entries("")

    async def _render_entries(self, query: str) -> None:
        scroll = self.query_one("#tr-scroll", VerticalScroll)
        await scroll.remove_children()
        needle = query.casefold()
        widgets = []
        self._prompt_widgets = []
        for entry in self.entries:
            if needle and needle not in entry.text.casefold():
                continue
            heading = Text(entry.role, style="bold")
            metadata = " ".join(part for part in (entry.ts, entry.model) if part)
            if metadata:
                heading.append(f"  {metadata}", style="dim")
            widget = Static(Text.assemble(heading, "\n", entry.text[:20_000]), classes=f"tr-{entry.role}")
            widgets.append(widget)
            if entry.role == "user":
                self._prompt_widgets.append(widget)
        if widgets:
            await scroll.mount(*widgets)
        self._jump_at = -1

    def action_search(self) -> None:
        search = self.query_one("#tr-search", Input)
        search.display = True
        search.focus()

    def action_jump(self, step: int) -> None:
        if not self._prompt_widgets:
            return
        self._jump_at = max(0, min(len(self._prompt_widgets) - 1, self._jump_at + int(step)))
        self.query_one("#tr-scroll", VerticalScroll).scroll_to_widget(
            self._prompt_widgets[self._jump_at], top=True,
        )

    def action_copy(self) -> None:
        text = "\n\n".join(f"[{entry.role}] {entry.text}" for entry in self.entries)
        try:
            self.app.copy_to_clipboard(text)
            self.app.notify("Transcript copied.")
        except Exception:
            self.app.notify("Clipboard is not available in this terminal.", severity="warning")

    def action_close(self) -> None:
        self.dismiss(None)

    def on_key(self, event: Any) -> None:
        if event.key == "escape":
            self.action_close()
        elif event.key == "slash":
            self.action_search()
        elif event.key == "left_curly_bracket":
            self.action_jump(-1)
        elif event.key == "right_curly_bracket":
            self.action_jump(1)
        elif event.key == "c":
            self.action_copy()

    @on(Input.Changed, "#tr-search")
    async def on_input_changed(self, event: Input.Changed) -> None:
        await self._render_entries(event.value)


class PaletteProvider(Provider):
    """Textual command-palette provider for application-defined navigation."""

    def _commands(self) -> list[tuple[str, str, Callable[[], Any]]]:
        getter = getattr(self.app, "palette_commands", None)
        return list(getter()) if getter else []

    async def discover(self) -> Hits:
        for title, help_text, callback in self._commands():
            yield DiscoveryHit(title, callback, help=help_text)

    async def search(self, query: str) -> Hits:
        matcher = self.matcher(query)
        for title, help_text, callback in self._commands():
            score = matcher.match(title)
            if score > 0:
                yield Hit(score, matcher.highlight(title), callback, help=help_text)