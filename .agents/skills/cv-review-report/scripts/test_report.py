import json
import subprocess
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("report.py").resolve()


class ReportTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.git("init", "-q")
        self.git("config", "user.email", "test@example.com")
        self.git("config", "user.name", "Test")
        (self.root / "rename.txt").write_text("unchanged\n", encoding="utf-8")
        (self.root / "delete.txt").write_text("deleted\n", encoding="utf-8")
        (self.root / "literal[1].txt").write_text("old\n", encoding="utf-8")
        (self.root / "binary.bin").write_bytes(b"old\0binary")
        context_lines = [f"context line {number}\n" for number in range(1, 81)]
        (self.root / "context.txt").write_text("".join(context_lines), encoding="utf-8")
        self.git("add", ".")
        self.git("commit", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD").strip()
        self.git("mv", "rename.txt", "renamed.txt")
        (self.root / "delete.txt").unlink()
        (self.root / "literal[1].txt").write_text("new\n", encoding="utf-8")
        (self.root / "binary.bin").write_bytes(b"new\0binary")
        (self.root / "new.txt").write_text("</script><script>bad()</script>", encoding="utf-8")
        (self.root / "__proto__").write_text("prototype name\n", encoding="utf-8")
        context_lines = (self.root / "context.txt").read_text(encoding="utf-8").splitlines(keepends=True)
        context_lines[19] = "changed context line 20\n"
        context_lines[59] = "changed context line 60\n"
        (self.root / "context.txt").write_text("".join(context_lines), encoding="utf-8")
        self.git("add", "-A")
        self.git("update-index", "--add", "--cacheinfo", "160000,aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,submodule")
        self.git("commit", "-qm", "head")
        self.head = self.git("rev-parse", "HEAD").strip()

    def git(self, *arguments):
        return subprocess.check_output(["git", *arguments], cwd=self.root, text=True)

    def run_report(self, *arguments, check=True):
        return subprocess.run(
            ["python3", str(SCRIPT), "--base", self.base, "--head", self.head, *map(str, arguments)],
            cwd=self.root, text=True, capture_output=True, check=check,
        )

    def inventory(self):
        path = self.root / "manifest.json"
        self.run_report("--manifest", path)
        return json.loads(path.read_text(encoding="utf-8"))

    def notes(self, inventory):
        return {
            "base": inventory["base"], "head": inventory["head"], "pr": 2000,
            "title": "</script><script>bad()</script>", "base_label": "主分支",
            "head_label": "功能分支", "verdict": "需补充验证", "overview": "评审概览",
            "files": {
                item["path"]: {
                    "summary": "文件改动概览",
                    "hunks": {hunk["id"]: "改动区块说明" for hunk in item["hunks"]},
                }
                for item in inventory["files"]
            },
        }

    def test_inventory_handles_file_types_and_literal_paths(self):
        inventory = self.inventory()
        files = {item["path"]: item for item in inventory["files"]}
        self.assertEqual(files["renamed.txt"]["old_path"], "rename.txt")
        self.assertEqual(files["delete.txt"]["status"], "D")
        self.assertEqual(files["new.txt"]["status"], "A")
        self.assertEqual(files["__proto__"]["status"], "A")
        self.assertEqual(files["new.txt"]["hunks"][0]["old_start"], 0)
        self.assertEqual(files["delete.txt"]["hunks"][0]["new_start"], 0)
        self.assertEqual(files["literal[1].txt"]["additions"], 1)
        self.assertEqual(files["literal[1].txt"]["deletions"], 1)
        self.assertEqual(len(files["context.txt"]["hunks"]), 2)
        self.assertIn("二进制文件", files["binary.bin"]["notice"])
        self.assertIn("子模块", files["submodule"]["notice"])
        self.assertEqual(files["submodule"]["new_info"]["object_id"], "a" * 40)

    def test_render_escapes_untrusted_text_and_preserves_no_newline(self):
        inventory = self.inventory()
        notes = self.notes(inventory)
        notes.pop("pr")
        notes_path = self.root / "notes.json"
        notes_path.write_text(json.dumps(notes), encoding="utf-8")
        output = self.root / "report.html"
        self.run_report("--notes", notes_path, "--output", output)
        html = output.read_text(encoding="utf-8")
        self.assertNotIn("</script><script>bad()", html)
        self.assertIn("\\u003c/script>", html)
        self.assertIn("[文件末尾没有换行符]", html)
        self.assertIn("本地提交评审", html)
        self.assertIn("已修改文件", html)
        self.assertIn("展开前", html)
        self.assertIn("所选改动说明", html)
        self.assertIn("新增 ${file.additions} 行", html)
        self.assertIn("删除 ${file.deletions} 行", html)
        self.assertIn("appendSyntaxHighlighted", html)
        self.assertIn("syntax-keyword", html)
        self.assertIn("appendHighlightedExplanation", html)
        self.assertIn("explanation-keyword", html)
        self.assertNotIn("#undefined", html)
        self.assertNotIn("__REPORT_DATA__", html)
        self.assertNotIn("Before · full file", html)
        self.assertNotIn("After · full file", html)
        self.assertIn("context-control", html)
        self.assertIn("#c66b4e", html)

    def test_rejects_stale_or_incomplete_explanations(self):
        inventory = self.inventory()
        notes = self.notes(inventory)
        notes["files"]["new.txt"]["hunks"] = {}
        notes_path = self.root / "notes.json"
        notes_path.write_text(json.dumps(notes), encoding="utf-8")
        result = self.run_report("--notes", notes_path, "--output", self.root / "report.html", check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("hunk IDs differ", result.stderr)
        notes["head"] = "stale"
        notes_path.write_text(json.dumps(notes), encoding="utf-8")
        result = self.run_report("--notes", notes_path, "--output", self.root / "report.html", check=False)
        self.assertIn("head does not match", result.stderr)


if __name__ == "__main__":
    unittest.main()
