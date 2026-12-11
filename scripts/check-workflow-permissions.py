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

# Level caps GitHub applies to individual scopes. Every other scope supports
# both read and write, so `read-all` / `write-all` are kept symbolic (below)
# instead of being expanded over an enumerated scope list: GitHub adds
# permissions over time and a hard-coded list drifts into false violations.
# `metadata` is always read-only and cannot be requested explicitly.
WRITE_ONLY_SCOPES = {"copilot-requests", "id-token"}
READ_ONLY_SCOPES = {"models", "vulnerability-alerts"}

# Scopes GitHub documents for the `permissions` block. Only used to decide
# whether an explicit caller grant is equivalent to `read-all` / `write-all`:
# if GitHub adds a scope, a grant that omits it is accepted here (a missed
# violation) rather than turning complete grants into false ones.
ALL_SCOPES = WRITE_ONLY_SCOPES | READ_ONLY_SCOPES | {
    "actions",
    "artifact-metadata",
    "attestations",
    "checks",
    "code-quality",
    "contents",
    "deployments",
    "discussions",
    "issues",
    "packages",
    "pages",
    "pull-requests",
    "security-events",
    "statuses",
}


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


class Shorthand:
    """Symbolic grant for `read-all` / `write-all`.

    The shorthand means "every permission GitHub defines", a list this script
    cannot copy without drifting as GitHub adds scopes, so it answers per scope
    on demand instead of expanding up front.
    """

    def __init__(self, level):
        self.level = level

    def level_for(self, scope):
        return supported_level(scope, self.level)


ALL_READ = Shorthand(READ)
ALL_WRITE = Shorthand(WRITE)


def granted(perms):
    """Permission block as a grant: a {scope: level} map or a shorthand."""
    if perms is None:
        return {}
    if perms == "read-all":
        return ALL_READ
    if perms == "write-all":
        return ALL_WRITE
    if not isinstance(perms, dict):
        raise ValueError(f"unsupported permissions block {perms!r}")
    return {
        scope: supported_level(scope, level_of(level))
        for scope, level in perms.items()
    }


def granted_level(grant, scope):
    if isinstance(grant, Shorthand):
        return grant.level_for(scope)
    if not grant:
        return 0
    return grant.get(scope, 0)


def grant_text(grant):
    if isinstance(grant, Shorthand):
        return f"{level_name(grant.level)}-all"
    return "no permissions" if not grant else "an explicit scope list"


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
                if isinstance(request, Shorthand):
                    # An all-scope request is satisfied by a shorthand grant of
                    # at least the same level, or by an explicit grant that
                    # covers every documented scope at its requested level.
                    if isinstance(caller_grant, Shorthand):
                        missing = [] if caller_grant.level >= request.level else ["all scopes"]
                    else:
                        missing = [
                            scope
                            for scope in sorted(ALL_SCOPES)
                            if granted_level(caller_grant, scope) < request.level_for(scope)
                        ]
                    if missing:
                        detail = ", ".join(missing[:6]) + (" ..." if len(missing) > 6 else "")
                        errors.append(
                            f"{path.name}: job {job_id!r} grants {grant_text(caller_grant)} "
                            f"but {callee_path.name} job {callee_job_id!r} requests "
                            f"{level_name(request.level)}-all; below it: {detail}"
                        )
                    continue
                for scope, need in request.items():
                    have = granted_level(caller_grant, scope)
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
