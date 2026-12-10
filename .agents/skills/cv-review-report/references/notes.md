# Report notes schema

Use the exact `base`, `head`, file paths and hunk IDs from `manifest.json`.
Every file requires a nonempty `summary`, including binary files and
metadata-only changes. Every hunk requires one nonempty explanation. All prose
is plain text, not HTML or Markdown. Do not include secrets in descriptions.

```json
{
  "base": "full merge-base SHA from manifest",
  "head": "full head SHA from manifest",
  "pr": 2000,
  "title": "PR title",
  "base_label": "main",
  "head_label": "feature/example",
  "verdict": "Request changes",
  "overview": "Review scope, evidence, key findings and merge recommendation.",
  "files": {
    "src/example.rs": {
      "summary": "What changes in this file and why it matters.",
      "hunks": {
        "1:1:0": "What this particular hunk changes, including relevant risks."
      }
    }
  }
}
```

For paths and IDs, copy from the manifest rather than the example. For a file
without textual hunks, use `"hunks": {}`. The `base_label` and `head_label`
identify branches; `base` is the actual merge-base commit, not necessarily the
current base branch tip. Omit `pr` for a local commit comparison; the report
then uses the title without a PR-number prefix. State missing verification or
uncertain behavior in the overview rather than guessing.
