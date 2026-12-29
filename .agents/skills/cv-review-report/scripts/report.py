#!/usr/bin/env python3
import argparse
import difflib
import json
import os
import subprocess
import sys
from pathlib import Path


MAX_BYTES = 2 * 1024 * 1024
MAX_LINES = 20000
TEMPLATE = Path(__file__).resolve().parent.parent / "assets" / "report.html"


def git(*arguments):
    result = subprocess.run(
        ["git", *arguments], stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    if result.returncode:
        raise ValueError(result.stderr.decode("utf-8", errors="replace").strip())
    return result.stdout


def commit(revision):
    return git("rev-parse", "--verify", f"{revision}^{{commit}}").decode().strip()


def changed_files(base, head):
    fields = git(
        "diff", "--no-ext-diff", "--name-status", "-z", "--find-renames", base, head, "--"
    ).split(b"\0")
    index = 0
    while index < len(fields) and fields[index]:
        status = fields[index].decode("ascii")
        index += 1
        old_path = os.fsdecode(fields[index])
        index += 1
        if status[0] in "RC":
            new_path = os.fsdecode(fields[index])
            index += 1
        else:
            new_path = old_path
        yield status, old_path, new_path


def read_blob(revision, path):
    entry = git("--literal-pathspecs", "ls-tree", "-z", revision, "--", path)
    if not entry:
        raise ValueError(f"{revision}: missing path {path!r}")
    metadata = entry.split(b"\t", 1)[0].split()
    if len(metadata) != 3:
        raise ValueError(f"{revision}: invalid tree entry for {path!r}")
    mode, kind, object_id = metadata
    entry_info = {
        "mode": mode.decode("ascii"),
        "kind": kind.decode("ascii"),
        "object_id": object_id.decode("ascii"),
    }
    if kind != b"blob":
        return None, "该内容不是普通文件（例如子模块），因此不显示。", entry_info
    object_id = object_id.decode("ascii")
    size = int(git("cat-file", "-s", object_id))
    if size > MAX_BYTES:
        return None, f"文件超过 {MAX_BYTES} 字节的显示上限。", entry_info
    content = git("cat-file", "blob", object_id)
    if b"\0" in content:
        return None, "二进制文件内容不显示。", entry_info
    try:
        lines = content.decode("utf-8").splitlines(keepends=True)
    except UnicodeDecodeError:
        return None, "文件不是 UTF-8 编码，内容不显示。", entry_info
    if len(lines) > MAX_LINES:
        return None, f"文件超过 {MAX_LINES} 行的显示上限。", entry_info
    return lines, None, entry_info


def file_data(base, head, status, old_path, new_path):
    old, old_error, old_info = ([], None, None) if status[0] == "A" else read_blob(base, old_path)
    new, new_error, new_info = ([], None, None) if status[0] == "D" else read_blob(head, new_path)
    item = {
        "path": new_path,
        "old_path": old_path,
        "status": status,
        "hunks": [],
        "old_lines": old,
        "new_lines": new,
        "old_info": old_info,
        "new_info": new_info,
        "notice": " ".join(error for error in (old_error, new_error) if error),
        "additions": 0,
        "deletions": 0,
    }
    if old is None or new is None:
        return item
    matcher = difflib.SequenceMatcher(None, old, new)
    for number, group in enumerate(matcher.get_grouped_opcodes(3)):
        old_start, old_end = group[0][1], group[-1][2]
        new_start, new_end = group[0][3], group[-1][4]
        old_count = old_end - old_start
        new_count = new_end - new_start
        old_line = old_start + bool(old_count)
        new_line = new_start + bool(new_count)
        hunk = {
            "id": f"{old_line}:{new_line}:{number}",
            "old_start": old_line,
            "old_count": old_count,
            "new_start": new_line,
            "new_count": new_count,
            "lines": [],
        }
        for operation, old_from, old_to, new_from, new_to in group:
            if operation == "equal":
                hunk["lines"].extend(
                    {"kind": "context", "old": old_index + 1, "new": new_index + 1, "text": old[old_index]}
                    for old_index, new_index in zip(range(old_from, old_to), range(new_from, new_to))
                )
            else:
                hunk["lines"].extend(
                    {"kind": "delete", "old": line + 1, "new": None, "text": old[line]}
                    for line in range(old_from, old_to)
                )
                hunk["lines"].extend(
                    {"kind": "add", "old": None, "new": line + 1, "text": new[line]}
                    for line in range(new_from, new_to)
                )
                item["deletions"] += old_to - old_from
                item["additions"] += new_to - new_from
        item["hunks"].append(hunk)
    return item


def build_data(base, head):
    return {
        "base": base,
        "head": head,
        "files": [
            file_data(base, head, status, old_path, new_path)
            for status, old_path, new_path in changed_files(base, head)
        ],
    }


def manifest(data):
    return {
        "base": data["base"],
        "head": data["head"],
        "files": [
            {
                key: value
                for key, value in item.items()
                if key not in ("old_lines", "new_lines", "hunks")
            }
            | {
                "hunks": [
                    {key: value for key, value in hunk.items() if key != "lines"}
                    for hunk in item["hunks"]
                ]
            }
            for item in data["files"]
        ],
    }


def require_text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label} must be a nonempty string")


def validate_notes(data, notes):
    if not isinstance(notes, dict):
        raise ValueError("notes must be an object")
    for key in ("base", "head"):
        if notes.get(key) != data[key]:
            raise ValueError(f"notes {key} does not match the resolved commit")
    if "pr" in notes and (
        not isinstance(notes["pr"], int) or isinstance(notes["pr"], bool) or notes["pr"] < 1
    ):
        raise ValueError("pr must be a positive integer when provided")
    for key in ("title", "base_label", "head_label", "verdict", "overview"):
        require_text(notes.get(key), key)
    files = notes.get("files")
    if not isinstance(files, dict):
        raise ValueError("files must be an object")
    expected_paths = {item["path"] for item in data["files"]}
    if set(files) != expected_paths:
        raise ValueError(f"file paths differ: missing={expected_paths - set(files)}, extra={set(files) - expected_paths}")
    for item in data["files"]:
        entry = files[item["path"]]
        if not isinstance(entry, dict):
            raise ValueError(f"{item['path']}: file notes must be an object")
        require_text(entry.get("summary"), f"{item['path']}: summary")
        hunks = entry.get("hunks")
        if not isinstance(hunks, dict):
            raise ValueError(f"{item['path']}: hunks must be an object")
        expected_hunks = {hunk["id"] for hunk in item["hunks"]}
        if set(hunks) != expected_hunks:
            raise ValueError(f"{item['path']}: hunk IDs differ: missing={expected_hunks - set(hunks)}, extra={set(hunks) - expected_hunks}")
        for identifier, explanation in hunks.items():
            require_text(explanation, f"{item['path']} hunk {identifier}")


def main():
    parser = argparse.ArgumentParser(description="Build an offline PR review report from two Git commits.")
    parser.add_argument("--base", required=True, help="reviewed merge-base commit")
    parser.add_argument("--head", required=True, help="reviewed head commit")
    parser.add_argument("--manifest", type=Path, help="write the file and hunk inventory")
    parser.add_argument("--notes", type=Path, help="read the review annotations")
    parser.add_argument("--output", type=Path, help="write the self-contained HTML report")
    arguments = parser.parse_args()
    if bool(arguments.manifest) == bool(arguments.notes) or bool(arguments.notes) != bool(arguments.output):
        parser.error("use --manifest alone, or --notes and --output together")
    data = build_data(commit(arguments.base), commit(arguments.head))
    if arguments.manifest:
        arguments.manifest.write_text(json.dumps(manifest(data), ensure_ascii=True, indent=2) + "\n", encoding="utf-8")
        return
    notes = json.loads(arguments.notes.read_text(encoding="utf-8"))
    validate_notes(data, notes)
    payload = json.dumps({"review": notes, "diff": data}, ensure_ascii=True).replace("<", "\\u003c")
    html = TEMPLATE.read_text(encoding="utf-8").replace("__REPORT_DATA__", payload)
    arguments.output.write_text(html, encoding="utf-8")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, json.JSONDecodeError) as error:
        print(f"report: {error}", file=sys.stderr)
        sys.exit(1)
