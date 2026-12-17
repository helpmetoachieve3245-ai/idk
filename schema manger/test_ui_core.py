"""Offline tests for the UI status and diff helpers."""
import os
import shutil
import subprocess
import tempfile
import unittest

from ui_core import (
    DiffUnavailable, StatusSnapshot, collect_working_tree_diff, format_status,
    parse_unified_diff, render_diff_lines,
)


SAMPLE_DIFF = """diff --git a/app.py b/app.py
@@ -1,2 +1,3 @@
 keep
-old
+new
+extra
"""


class DiffTests(unittest.TestCase):
    def test_parse_and_render(self):
        files = parse_unified_diff(SAMPLE_DIFF)
        self.assertEqual(len(files), 1)
        self.assertEqual((files[0].added, files[0].removed), (2, 1))
        styles = {style for style, _ in render_diff_lines(files[0].patch)}
        self.assertTrue({"add", "del", "hunk"} <= styles)

    @unittest.skipUnless(shutil.which("git"), "git not installed")
    def test_collect_disables_textconv(self):
        with tempfile.TemporaryDirectory() as root:
            run = lambda *args: subprocess.run(
                ["git", "-C", root, *args], check=True, capture_output=True,
            )
            run("init", "-q")
            run("config", "user.email", "test@example.invalid")
            run("config", "user.name", "UI test")
            path = os.path.join(root, "file.txt")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("before\n")
            run("add", ".")
            run("commit", "-qm", "initial")
            marker = os.path.join(root, "textconv-ran")
            run("config", "diff.evil.textconv", f"sh -c 'touch {marker}; cat' --")
            with open(os.path.join(root, ".gitattributes"), "w", encoding="utf-8") as handle:
                handle.write("*.txt diff=evil\n")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("before\nafter\n")
            files = {item.path: item for item in collect_working_tree_diff(root)}
            self.assertEqual(files["file.txt"].added, 1)
            self.assertFalse(os.path.exists(marker))

    def test_non_repository(self):
        with tempfile.TemporaryDirectory() as root:
            with self.assertRaises(DiffUnavailable):
                collect_working_tree_diff(root)


class StatusTests(unittest.TestCase):
    def test_status_marks_unsandboxed_execution_red(self):
        segments = format_status(StatusSnapshot(
            model="test-model", git_branch="main", git_dirty=2,
            mcp_connected=1, mcp_total=2, bg_tasks=3, sandbox="off",
        ))
        self.assertIn(("red", "sandbox:off"), segments)
        self.assertIn(("magenta", "main ±2"), segments)
        self.assertIn(("green", "MCP 1/2"), segments)
        self.assertIn(("cyan", "3 bg"), segments)


if __name__ == "__main__":
    unittest.main(verbosity=2)