#!/usr/bin/env python3
#
# Fixture tests for check-workflow-permissions.py. Each case builds a temporary
# workflow tree, runs the checker against it as CI does, and asserts the exit
# code plus the expected message, so paths no repository workflow exercises
# cannot silently regress to green.
#
# Usage: scripts/test_check_workflow_permissions.py

import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

CHECKER = Path(__file__).resolve().with_name("check-workflow-permissions.py")


def run_checker(root):
    return subprocess.run(
        [sys.executable, str(CHECKER), str(root)],
        capture_output=True,
        text=True,
    )


class CheckerTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def write(self, name, text):
        path = self.root / ".github" / "workflows" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text))

    def assert_fails(self, *messages):
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        for message in messages:
            self.assertIn(message, result.stdout)
        return result

    def assert_passes(self):
        result = run_checker(self.root)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("OK:", result.stdout)

    def test_local_chain_inherits_caller_grant(self):
        self.write("caller.yml", """\
            on: push
            jobs:
              call:
                permissions:
                  contents: read
                uses: ./.github/workflows/middle.yml
            """)
        self.write("middle.yml", """\
            on: workflow_call
            jobs:
              call:
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            jobs:
              wide:
                permissions:
                  contents: write
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_fails(
            "middle.yml: job 'call' grants contents: read",
            "leaf.yml job 'wide' requests contents: write",
        )

    def test_none_grant_rejects_any_request(self):
        self.write("caller.yml", """\
            on: push
            jobs:
              call:
                permissions: {}
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            jobs:
              reader:
                permissions:
                  contents: read
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_fails("caller.yml: job 'call' grants contents: none")

    def test_write_all_covers_capped_and_recently_added_scopes(self):
        # The shorthand means "all of the available permissions": every scope
        # below is covered at its supported cap, including scopes a hard-coded
        # list would lag behind on.
        self.write("caller.yaml", """\
            on: push
            jobs:
              call:
                permissions: write-all
                uses: ./.github/workflows/leaf.yaml
            """)
        self.write("leaf.yaml", """\
            on: workflow_call
            jobs:
              caps:
                permissions:
                  id-token: write
                  copilot-requests: write
                  models: write
                  vulnerability-alerts: read
                  code-quality: write
                  contents: none
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_passes()

    def test_read_all_leaves_write_only_scopes_unset(self):
        self.write("caller.yml", """\
            on: push
            jobs:
              call:
                permissions: read-all
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            jobs:
              token:
                permissions:
                  id-token: write
                  copilot-requests: write
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_fails(
            "caller.yml: job 'call' grants id-token: none",
            "caller.yml: job 'call' grants copilot-requests: none",
        )

    def test_partial_explicit_grant_cannot_cover_shorthand_callee(self):
        self.write("caller.yml", """\
            on: push
            jobs:
              call:
                permissions:
                  contents: write
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            permissions: write-all
            jobs:
              any:
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_fails(
            "caller.yml: job 'call' grants an explicit scope list",
            "leaf.yml job 'any' requests write-all",
        )

    def test_complete_explicit_grant_covers_shorthand_callee(self):
        # Every documented scope at its supported level is equivalent to
        # write-all, so a shorthand callee must not be rejected for it.
        self.write("caller.yml", """\
            on: push
            jobs:
              call:
                permissions:
                  actions: write
                  artifact-metadata: write
                  attestations: write
                  checks: write
                  code-quality: write
                  contents: write
                  copilot-requests: write
                  deployments: write
                  discussions: write
                  id-token: write
                  issues: write
                  models: read
                  packages: write
                  pages: write
                  pull-requests: write
                  security-events: write
                  statuses: write
                  vulnerability-alerts: read
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            permissions: write-all
            jobs:
              any:
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_passes()

    def test_complete_explicit_grant_covers_read_all_callee(self):
        # write-only scopes are not part of a read-all request, so a complete
        # readable-scope list is equivalent to read-all.
        self.write("caller.yml", """\
            on: push
            jobs:
              call:
                permissions:
                  actions: read
                  artifact-metadata: read
                  attestations: read
                  checks: read
                  code-quality: read
                  contents: read
                  deployments: read
                  discussions: read
                  issues: read
                  models: read
                  packages: read
                  pages: read
                  pull-requests: read
                  security-events: read
                  statuses: read
                  vulnerability-alerts: read
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            permissions: read-all
            jobs:
              any:
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_passes()

    def test_explicit_grant_missing_one_scope_fails_shorthand_request(self):
        # Equivalent to read-all except `contents`: the one missing scope must
        # still be reported, so the comparison cannot degrade to "list is long
        # enough".
        self.write("caller.yml", """\
            on: push
            jobs:
              call:
                permissions:
                  actions: read
                  artifact-metadata: read
                  attestations: read
                  checks: read
                  code-quality: read
                  deployments: read
                  discussions: read
                  issues: read
                  models: read
                  packages: read
                  pages: read
                  pull-requests: read
                  security-events: read
                  statuses: read
                  vulnerability-alerts: read
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            permissions: read-all
            jobs:
              any:
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_fails(
            "requests read-all; below it: contents",
        )

    def test_yaml_caller_workflow_is_discovered(self):
        self.write("release.yaml", """\
            on:
              release:
                types: [published]
            permissions:
              contents: read
            jobs:
              publish:
                uses: ./.github/workflows/leaf.yml
            """)
        self.write("leaf.yml", """\
            on: workflow_call
            jobs:
              writer:
                permissions:
                  contents: write
                runs-on: ubuntu-latest
                steps: []
            """)
        self.assert_fails("release.yaml: job 'publish' grants contents: read")


if __name__ == "__main__":
    unittest.main()
