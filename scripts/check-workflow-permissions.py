#!/usr/bin/env python3
#
# Fail when a reusable-workflow caller job grants less than a nested job of the
# called workflow requests.
#
# GitHub validates the nested-job permissions against the caller job's grant
# when the caller workflow is triggered, not at PR time: a narrower caller makes
# the whole workflow invalid and the run ends as startup_failure with zero jobs
# (see release #2850). This check turns that failure class into a PR-time error.
#
# When a called workflow declares no permissions of its own, its jobs inherit
# the caller's grant, so local call chains are traversed with that inherited
# grant instead of being skipped as repository defaults.
#
# Usage: scripts/check-workflow-permissions.py [ROOT]

import sys
from pathlib import Path

import yaml

READ = 1
WRITE = 2

# Scopes accepted under `permissions:`. `metadata` is always read-only and
# cannot be requested explicitly, so it is not listed.
SCOPES = (
    "actions",
    "artifact-metadata",
    "attestations",
    "checks",
    "contents",
    "deployments",
    "discussions",
    "id-token",
    "issues",
    "models",
    "packages",
    "pages",
    "pull-requests",
    "repository-projects",
    "security-events",
    "statuses",
)
# `id-token` only accepts write/none, so `read-all` leaves it unset.
WRITE_ONLY_SCOPES = {"id-token"}
# `models` caps at read even under `write-all`.
READ_ONLY_SCOPES = {"models"}


def level_name(level):
    return {WRITE: "write", READ: "read", 0: "none"}[level]


def level_of(value):
    if value == "write":
        return WRITE
    if value == "read":
        return READ
    if value == "none":
        return 0
    raise ValueError(f"unknown permission level {value!r}")


def supported_level(scope, level):
    """Clamp a requested level to what GitHub supports for `scope`."""
    if scope in WRITE_ONLY_SCOPES:
        return WRITE if level >= WRITE else 0
    if scope in READ_ONLY_SCOPES:
        return READ if level >= READ else 0
    return level


def granted(perms):
    """Permission block as concrete {scope: level}.

    `read-all`/`write-all` are expanded into the supported scopes so a caller
    granting each scope explicitly compares equal to one using the shorthand,
    and a shorthand callee request is compared scope by scope.
    """
    if perms is None:
        return {}
    if perms in ("write-all", "read-all"):
        level = WRITE if perms == "write-all" else READ
        return {
            scope: supported_level(scope, level)
            for scope in SCOPES
            if supported_level(scope, level)
        }
    if not isinstance(perms, dict):
        raise ValueError(f"unsupported permissions block {perms!r}")
    return {
        scope: supported_level(scope, level_of(level))
        for scope, level in perms.items()
    }


def effective(doc, job, inherited=None):
    """Explicit permission set governing `job`.

    A job-level block replaces the workflow-level block. When neither is set the
    job inherits the grant of the caller job that invoked this workflow
    (`inherited`); None means the repository default still applies and there is
    nothing to verify.
    """
    if "permissions" in job:
        return granted(job.get("permissions"))
    if "permissions" in doc:
        return granted(doc.get("permissions"))
    return inherited


def local_target(uses):
    if not isinstance(uses, str) or not uses.startswith("./"):
        return None
    if not uses.endswith((".yml", ".yaml")):
        return None
    return uses


def load(path):
    data = yaml.safe_load(path.read_text())
    return data if isinstance(data, dict) else {}


def check(root):
    errors = []
    calls = set()

    def walk(path, doc, inherited, chain):
        if path in chain:
            return
        chain = chain + (path,)
        jobs = doc.get("jobs")
        for job_id, job in (jobs or {}).items():
            if not isinstance(job, dict):
                continue
            uses = local_target(job.get("uses"))
            if uses is None:
                continue
            if "${{" in uses:
                print(f"note: {path.name}: job {job_id!r} uses a dynamic target; skipped")
                continue
            calls.add((str(path), job_id))
            callee_path = root / uses
            if not callee_path.is_file():
                errors.append(f"{path.name}: job {job_id!r} calls {uses}, which does not exist")
                continue
            caller_grant = effective(doc, job, inherited)
            if caller_grant is None:
                print(
                    f"note: {path.name}: job {job_id!r} sets no explicit permissions; "
                    "the repository default applies, nothing to verify"
                )
                continue
            callee = load(callee_path)
            for callee_job_id, callee_job in (callee.get("jobs") or {}).items():
                if not isinstance(callee_job, dict):
                    continue
                request = effective(callee, callee_job, caller_grant)
                for scope, need in (request or {}).items():
                    have = caller_grant.get(scope, 0)
                    if have < need:
                        errors.append(
                            f"{path.name}: job {job_id!r} grants {scope}: {level_name(have)} "
                            f"but {callee_path.name} job {callee_job_id!r} requests "
                            f"{scope}: {level_name(need)}"
                        )
            walk(callee_path, callee, caller_grant, chain)

    workflows = root / ".github" / "workflows"
    for path in sorted({*workflows.glob("*.yml"), *workflows.glob("*.yaml")}):
        walk(path, load(path), None, ())
    return len(calls), list(dict.fromkeys(errors))


def main():
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
    calls, errors = check(root)
    for error in errors:
        print(f"error: {error}")
    if errors:
        print(f"\n{len(errors)} permission violation(s) across {calls} reusable-workflow call(s)")
        return 1
    print(f"OK: {calls} reusable-workflow call(s) grant everything their nested jobs request")
    return 0


if __name__ == "__main__":
    sys.exit(main())
