"""Pure status and working-tree diff helpers for the Textual UI."""
from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass
from typing import Optional, Sequence


class DiffUnavailable(RuntimeError):
    pass


@dataclass
class FileDiff:
    path: str
    status: str
    added: int = 0
    removed: int = 0
    patch: str = ""


def parse_unified_diff(text: str) -> list[FileDiff]:
    files: list[FileDiff] = []
    current: Optional[FileDiff] = None
    in_hunk = False
    buffer: list[str] = []

    def flush() -> None:
        if current is not None:
            current.patch = "\n".join(buffer)

    for line in text.splitlines():
        if line.startswith("diff --git "):
            flush()
            buffer = [line]
            rest = line[len("diff --git "):]
            path = rest.split(" b/", 1)[-1] if " b/" in rest else rest
            current = FileDiff(path=path, status="modified")
            files.append(current)
            in_hunk = False
            continue
        if current is None:
            continue
        buffer.append(line)
        if line.startswith("new file mode"):
            current.status = "added"
        elif line.startswith("deleted file mode"):
            current.status = "deleted"
        elif line.startswith(("Binary files", "GIT binary patch")):
            current.status = "binary"
        elif line.startswith("+++ b/"):
            current.path = line[6:]
        elif line.startswith("@@"):
            in_hunk = True
        elif in_hunk:
            if line.startswith("+") and not line.startswith("+++"):
                current.added += 1
            elif line.startswith("-") and not line.startswith("---"):
                current.removed += 1
    flush()
    return files


def render_diff_lines(patch: str) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    metadata = (
        "diff --git", "index ", "--- ", "+++ ", "new file", "deleted file",
        "similarity", "rename ",
    )
    for line in patch.splitlines():
        if line.startswith("@@"):
            out.append(("hunk", line))
        elif line.startswith(metadata):
            out.append(("meta", line))
        elif line.startswith("+"):
            out.append(("add", line))
        elif line.startswith("-"):
            out.append(("del", line))
        else:
            out.append(("ctx", line))
    return out


_GIT_SAFE = (
    "git", "-c", "core.quotepath=false", "-c", "core.fsmonitor=false",
    "-c", "core.hooksPath=/dev/null",
)


def _git(root: str, *args: str, timeout: float = 10.0) -> subprocess.CompletedProcess:
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_TERMINAL_PROMPT": "0"}
    try:
        return subprocess.run(
            [*_GIT_SAFE, "-C", root, *args], capture_output=True, text=True,
            timeout=timeout, env=env, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise DiffUnavailable(str(error)) from error


def collect_working_tree_diff(
    root: str,
    base: str = "HEAD",
    max_untracked: int = 200,
) -> list[FileDiff]:
    """Collect local changes without running external diff or textconv drivers."""
    probe = _git(root, "rev-parse", "--is-inside-work-tree")
    if probe.returncode != 0:
        raise DiffUnavailable("not a git repository")
    diff = _git(root, "diff", "--no-color", "--no-ext-diff", "--no-textconv", base)
    if diff.returncode != 0:
        diff = _git(root, "diff", "--no-color", "--no-ext-diff", "--no-textconv")
    files = parse_unified_diff(diff.stdout)
    listing = _git(root, "ls-files", "--others", "--exclude-standard", "-z")
    names = [name for name in listing.stdout.split("\0") if name][:max_untracked]
    for name in names:
        full = os.path.join(root, name)
        try:
            if os.path.islink(full) or not os.path.isfile(full):
                continue
            with open(full, "rb") as handle:
                data = handle.read(65_536)
        except OSError:
            continue
        if b"\0" in data:
            files.append(FileDiff(name, "binary", patch=f"Binary file {name}"))
            continue
        lines = data.decode("utf-8", "replace").splitlines()
        body = "\n".join(f"+{line}" for line in lines)
        patch = (
            f"diff --git a/{name} b/{name}\nnew file\n--- /dev/null\n+++ b/{name}\n"
            f"@@ -0,0 +1,{len(lines)} @@\n{body}"
        )
        files.append(FileDiff(name, "untracked", added=len(lines), patch=patch))
    return sorted(files, key=lambda item: item.path)


@dataclass
class StatusSnapshot:
    model: str = ""
    context_used: int = 0
    context_limit: int = 0
    git_branch: str = ""
    git_dirty: int = 0
    mcp_connected: int = 0
    mcp_total: int = 0
    bg_tasks: int = 0
    sandbox: str = "off"


def context_percent(used: int, limit: int) -> int:
    return 0 if limit <= 0 else min(100, round(100 * used / limit))


def format_status(
    snapshot: StatusSnapshot,
    fields: Sequence[str] = ("model", "git", "mcp", "tasks", "sandbox"),
) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for name in fields:
        if name == "model" and snapshot.model:
            out.append(("bold", snapshot.model))
        elif name == "context" and snapshot.context_limit:
            percent = context_percent(snapshot.context_used, snapshot.context_limit)
            style = "red" if percent >= 90 else "yellow" if percent >= 70 else "green"
            out.append((style, f"ctx {percent}%"))
        elif name == "git" and snapshot.git_branch:
            dirty = f" ±{snapshot.git_dirty}" if snapshot.git_dirty else ""
            out.append(("magenta", f"{snapshot.git_branch}{dirty}"))
        elif name == "mcp" and snapshot.mcp_total:
            style = "green" if snapshot.mcp_connected else "dim"
            out.append((style, f"MCP {snapshot.mcp_connected}/{snapshot.mcp_total}"))
        elif name == "tasks" and snapshot.bg_tasks:
            out.append(("cyan", f"{snapshot.bg_tasks} bg"))
        elif name == "sandbox":
            style = "green" if snapshot.sandbox != "off" else "red"
            out.append((style, f"sandbox:{snapshot.sandbox}"))
    return out


def read_git_status(root: str) -> tuple[str, int]:
    """Return branch and dirty-file count; unavailable repositories yield empty status."""
    try:
        branch = _git(root, "rev-parse", "--abbrev-ref", "HEAD")
        status = _git(root, "status", "--porcelain")
    except DiffUnavailable:
        return "", 0
    if branch.returncode != 0 or status.returncode != 0:
        return "", 0
    return branch.stdout.strip(), sum(bool(line.strip()) for line in status.stdout.splitlines())