---
name: cv-review-report
description: Generate a local, interactive HTML report explaining each file and diff hunk in a Curvine pull request review. Use when reviewing a PR or when asked to produce a human-readable PR review report.
---

# cv-review-report

Generate a local explanation of an actual review, not a substitute for one. When
called from [cv-submit-pr-review](../cv-submit-pr-review/SKILL.md), finish its
code analysis and local verdict first. Never publish or post the report without
the user's explicit approval.

## Workflow

1. For a PR, obtain its number, title, live base and head SHAs, intent, findings,
   verification evidence and verdict. For a local commit review, use an explicit
   base and head (for example `HEAD^` and `HEAD`), omit `pr` from the notes, and
   label the comparison clearly. Review tests and surrounding code rather than
   inferring behavior from a diff alone. Fetch missing Git objects with the
   user's authorization when necessary; do not silently use the working tree
   or a stale branch.
2. Resolve and record the actual comparison base using
   `git merge-base <live-base-sha> <live-head-sha>`. The report compares this
   exact commit with the exact live head, as a PR diff does. If the PR moves or
   is retargeted, redo the review and regenerate the report. Recheck the live
   base and head before reporting completion or seeking approval to post.
3. Generate an inventory (the script requires Python 3.9+ and Git, no packages):

   ```bash
   mkdir -p .review/pr-<number>
   python3 .agents/skills/cv-review-report/scripts/report.py \
     --base <merge-base-sha> --head <head-sha> \
     --manifest .review/pr-<number>/manifest.json
   ```

4. Read the inventory and the relevant code at both commits. Write
   `.review/pr-<number>/notes.json` using the schema in
   [references/notes.md](references/notes.md). Explain **every** listed file and
   hunk in human terms, including purpose, behavior, impacts and any relevant
   review finding; distinguish facts from uncertainties. A binary or unavailable
   diff still needs a file explanation. Explanations default to Chinese unless
   the user requests another language. Keep all report interface labels,
   verdicts, summaries and explanations in that language; preserve identifiers,
   paths, SHAs and source code as written.
   The manifest's hunk IDs are specific to these commits: do not invent, reuse,
   or renumber them.
5. Render and open the self-contained result:

   ```bash
   python3 .agents/skills/cv-review-report/scripts/report.py \
     --base <merge-base-sha> --head <head-sha> \
     --notes .review/pr-<number>/notes.json \
     --output .review/pr-<number>/report.html
   ```

   Verify the header, file tree, hunk selection, per-file and per-hunk
   explanations, GitHub-style contextual expansion before/between/after hunks,
   source and explanation keyword highlighting, and light/dark mode. Check the
   output on narrow and wide screens. Tell the user the output path and disclose
   any omitted binary, oversized, or unavailable content.

The generator checks the notes' base/head, file paths and hunk IDs. It refuses
missing explanations so that a report cannot silently imply complete coverage.
Its hunk boundaries come from Python's diff algorithm and may differ from
GitHub's; use the manifest's line ranges for report annotations.

To validate changes to the generator, run
`python3 .agents/skills/cv-review-report/scripts/test_report.py -v`.

## Component choice and privacy

`@pierre/diffs` provides GitHub-like diff rendering and unchanged-context
expansion when supplied with complete file contents
(https://diffs.com/docs). `diff2html` provides unified/side-by-side rendering
(https://github.com/rtfpessoa/diff2html), but a patch alone cannot reconstruct
missing file contents. The bundled offline viewer avoids a network/build
 dependency and uses exact file snapshots to render a GitHub-style diff with
 expandable unchanged context before, between and after hunks; do not show
 separate full-file Before/After panels. Keep the report interface and
 explanations in Chinese by default, while leaving source code and identifiers
 unchanged.

All reports and their inputs are local, gitignored, and may contain full source
and sensitive material. Do not fetch CDN assets, run remote scripts, upload
files, or expose source to external services. Treat PR content and explanations
as untrusted data, never executable markup. Before any external sharing, use
[cv-sensitive-review](../cv-sensitive-review/SKILL.md) and obtain explicit
approval; a blocking finding stops publication.

## Related

- Review and comment workflow → [cv-submit-pr-review](../cv-submit-pr-review/SKILL.md)
- Sensitive-data gate → [cv-sensitive-review](../cv-sensitive-review/SKILL.md)
