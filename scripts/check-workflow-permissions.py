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
# Usage: scripts/check-workflow-permissions.py [ROOT]

import sys
from pathlib import Path

import yaml

READ = 1
WRITE = 2


def level_name(level):
    return {WRITE: "write", READ: "read", 0: "none"}[level]


def level_of(value):
    if value == "write":
        return WRITE
    if value == "read":
        return READ
    raise ValueError(f"unknown permission level {value!r}")


def granted(perms):
    """Permission block as {scope: level}; "*" covers read-all/write-all."""
    if perms is None:
        return {}
    if perms == "write-all":
        return {"*": WRITE}
    if perms == "read-all":
        return {"*": READ}
    if not isinstance(perms, dict):
        raise ValueError(f"unsupported permissions block {perms!r}")
    return {scope: level_of(level) for scope, level in perms.items()}


def effective(doc, job):
    """Explicit permission set governing `job`, or None when unspecified.

    A job-level block replaces the workflow-level block; when neither is set the
    job inherits the repository default and there is nothing to verify.
    """
    if "permissions" in job:
        return granted(job.get("permissions"))
    if "permissions" in doc:
        return granted(doc.get("permissions"))
    return None


def allowed(grant, scope):
    return max(grant.get(scope, 0), grant.get("*", 0))


def load(path):
    data = yaml.safe_load(path.read_text())
    return data if isinstance(data, dict) else {}


def check(root):
    errors = []
    calls = 0
    for path in sorted((root / ".github" / "workflows").glob("*.yml")):
        doc = load(path)
        jobs = doc.get("jobs")
        for job_id, job in (jobs or {}).items():
            if not isinstance(job, dict):
                continue
            uses = job.get("uses")
            if not isinstance(uses, str) or not uses.startswith("./"):
                continue
            if not uses.endswith((".yml", ".yaml")):
                continue
            if "${{" in uses:
                print(f"note: {path.name}: job {job_id!r} uses a dynamic target; skipped")
                continue
            calls += 1
            callee_path = root / uses
            if not callee_path.is_file():
                errors.append(f"{path.name}: job {job_id!r} calls {uses}, which does not exist")
                continue
            caller_grant = effective(doc, job)
            if caller_grant is None:
                print(
                    f"note: {path.name}: job {job_id!r} sets no explicit permissions; "
                    "the repository default applies, nothing to verify"
                )
                continue
            callee = load(callee_path)
            callee_jobs = callee.get("jobs")
            for callee_job_id, callee_job in (callee_jobs or {}).items():
                if not isinstance(callee_job, dict):
                    continue
                request = effective(callee, callee_job)
                if request is None:
                    continue
                for scope, need in request.items():
                    have = allowed(caller_grant, scope)
                    if have < need:
                        errors.append(
                            f"{path.name}: job {job_id!r} grants {scope}: {level_name(have)} "
                            f"but {callee_path.name} job {callee_job_id!r} requests "
                            f"{scope}: {level_name(need)}"
                        )
    return calls, errors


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
