"""Offline MCP directory token and labeled search-quality measurement."""
from __future__ import annotations

from types import SimpleNamespace

from litellm import token_counter

import mcp_runtime


MODEL = "groq/openai/gpt-oss-120b"


def _tool(name: str, description: str, parameters: dict[str, str]):
    return SimpleNamespace(
        name=name,
        description=f"Untrusted server description: {description}",
        input_json_schema={
            "type": "object",
            "properties": {
                parameter: {"type": "string", "description": detail}
                for parameter, detail in parameters.items()
            },
        },
        mcp_info={"serverName": name.split("__")[1]},
    )


def main() -> None:
    tools = {
        "mcp__issue_tracker__create_issue": _tool(
            "mcp__issue_tracker__create_issue",
            "Create a bug report or ticket with title and body.",
            {"title": "Short issue title", "body": "Bug report details"},
        ),
        "mcp__issue_tracker__list_issues": _tool(
            "mcp__issue_tracker__list_issues",
            "Search existing issues and tickets by status or label.",
            {"query": "Issue search terms", "state": "Open or closed status"},
        ),
        "mcp__issue_tracker__update_issue": _tool(
            "mcp__issue_tracker__update_issue",
            "Edit an existing issue title, summary, or status.",
            {"issue_id": "Issue identifier", "summary": "Updated summary"},
        ),
        "mcp__calendar__create_event": _tool(
            "mcp__calendar__create_event",
            "Schedule a calendar event or team meeting.",
            {"title": "Meeting title", "start_time": "Event start time"},
        ),
        "mcp__calendar__delete_event": _tool(
            "mcp__calendar__delete_event",
            "Cancel a scheduled calendar event.",
            {"event_id": "Calendar event identifier"},
        ),
        "mcp__files__search_files": _tool(
            "mcp__files__search_files",
            "Find files by filename or matching content.",
            {"query": "Filename or content search", "path": "Folder to search"},
        ),
        "mcp__docs__search_docs": _tool(
            "mcp__docs__search_docs",
            "Search documentation pages for a topic or phrase.",
            {"query": "Documentation topic", "section": "Optional docs section"},
        ),
        "mcp__mail__send_message": _tool(
            "mcp__mail__send_message",
            "Send an email message to a recipient.",
            {"recipient": "Email address", "subject": "Message subject"},
        ),
    }
    labeled_queries = [
        ("create a bug report ticket", "mcp__issue_tracker__create_issue"),
        ("search existing tickets by label", "mcp__issue_tracker__list_issues"),
        ("edit an issue summary", "mcp__issue_tracker__update_issue"),
        ("schedule a team meeting", "mcp__calendar__create_event"),
        ("cancel a calendar event", "mcp__calendar__delete_event"),
        ("find a file by filename", "mcp__files__search_files"),
        ("search documentation for a topic", "mcp__docs__search_docs"),
        ("send an email to a recipient", "mcp__mail__send_message"),
    ]

    top1 = 0
    recall_at_5 = 0
    reciprocal_rank_sum = 0.0
    for query, expected_name in labeled_queries:
        ranked = mcp_runtime.rank_mcp_tools(query, tools)
        names = [name for _score, name, _tool_value in ranked]
        if names and names[0] == expected_name:
            top1 += 1
        if expected_name in names[:5]:
            recall_at_5 += 1
        if expected_name in names:
            reciprocal_rank_sum += 1 / (names.index(expected_name) + 1)

    directory_manager = mcp_runtime.MCPManager("/nonexistent/offline-mcp-config.json")
    directory_manager._server_configs = {
        "calendar": {"description": "Calendar events and team scheduling."},
        "docs": {"description": "Internal documentation search."},
        "files": {"description": "Project files and source search."},
        "issue_tracker": {"description": "Issue tracking, tickets, and bug reports."},
    }
    for server_name in directory_manager._server_configs:
        descriptors = [
            {"tool_name": f"mcp__{server_name}__tool_{index:02d}"}
            for index in range(12)
        ]
        directory_manager._cached_catalogs[server_name] = {
            "descriptors": descriptors,
            "stale": False,
        }
    directory = directory_manager.model_directory()
    assert "mcp__issue_tracker__tool_11" in directory
    directory_tokens = token_counter(
        model=MODEL,
        messages=[{"role": "user", "content": directory}],
    )

    large_directory_manager = mcp_runtime.MCPManager(
        "/nonexistent/large-offline-mcp-config.json",
    )
    large_directory_manager._server_configs = {
        "github": {"description": "GitHub repository and pull request tools."},
    }
    verbs = ("list", "search", "create", "get", "update", "delete")
    large_directory_manager._cached_catalogs["github"] = {
        "descriptors": [
            {"tool_name": f"mcp__github__{verbs[index % len(verbs)]}_resource_{index:02d}"}
            for index in range(46)
        ],
        "stale": False,
    }
    large_directory = large_directory_manager.model_directory()
    assert "grouped:" in large_directory
    assert "callable prefix: `mcp__github__*`" in large_directory
    assert "list_*" in large_directory
    assert "ToolSearch list mode" in large_directory
    top1_accuracy = top1 / len(labeled_queries)
    recall_at_5_rate = recall_at_5 / len(labeled_queries)
    mean_reciprocal_rank = reciprocal_rank_sum / len(labeled_queries)

    print(f"Resident directory: {len(directory)} chars, {directory_tokens} {MODEL} tokens")
    print("Large directory: action groups used for 46 cached tool names")
    print(
        f"Synthetic search benchmark: top-1={top1}/{len(labeled_queries)} "
        f"({top1_accuracy:.1%}), Recall@5={recall_at_5}/{len(labeled_queries)} "
        f"({recall_at_5_rate:.1%}), MRR={mean_reciprocal_rank:.3f}"
    )
    print("Measurement is deterministic synthetic coverage, not live query telemetry.")
    assert directory_tokens > 0
    assert top1_accuracy >= 0.75, "Search top-1 fell below the offline benchmark floor"
    assert recall_at_5_rate == 1.0, "Expected tools must remain in the top five"


main()
