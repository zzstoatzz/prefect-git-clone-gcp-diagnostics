"""
Diagnostic for prefect git clone failures inside GCP Cloud Run Jobs.

Background
----------
Prefect's `GitRepository._clone_repo` discards `git`'s stderr entirely unless
it matches one of ~7 hardcoded substrings. That makes failures of the form

    RuntimeError: Failed to clone repository '...' with exit code 1.

opaque -- there's no way to tell from the message whether git is complaining
about auth, network, rate limiting, or something else.

This script monkey-patches `_clone_repo` so that on any failure the raw (but
credential-sanitized) stderr is printed. It then runs `Flow.afrom_source` in
a configurable pattern (sequential / gather) and prints `/tmp` usage around
each iteration so you can also tell whether `TemporaryDirectory` cleanup is
doing its job.

Configuration (all via env vars)
--------------------------------
REPO          - git URL to clone. Can include auth, e.g.
                https://x-access-token:ghp_XXX@github.com/<org>/<repo>.git
ENTRYPOINT    - prefect entrypoint (e.g. "flows/hello.py:hello"). If the
                entrypoint doesn't exist we still measure the clone -- the
                ValueError after clone is ignored so you can point at any
                path inside the repo.
MODE          - "sequential" (default) or "gather"
N_ITERATIONS  - int, default 20
SNAPSHOT_TMP  - "1" to log /tmp usage before/after each iteration, "0" to
                skip. Default "1".

Exit 0 on success for every iteration, exit 1 if any iteration failed.
"""

from __future__ import annotations

import asyncio
import os
import re
import shutil
import subprocess
import sys
import time
import traceback

from prefect.flows import Flow
from prefect.runner.storage import GitRepository


_URL_AUTH_PATTERN = re.compile(r"(https?://)[^/\s@]+@", flags=re.IGNORECASE)


def _sanitize(text: str) -> str:
    """Strip inline basic-auth creds from URLs the git binary likes to echo."""
    if not text:
        return text
    return _URL_AUTH_PATTERN.sub(r"\1", text)


def patch_clone_repo_to_surface_stderr() -> None:
    """Install a wrapper around GitRepository._clone_repo so failed clones
    print their (sanitized) git stderr. Without this, the caller only sees
    the bare exit code."""
    original = GitRepository._clone_repo

    async def patched(self):
        try:
            return await original(self)
        except RuntimeError as exc:
            cause = exc.__cause__
            stderr = None
            if isinstance(cause, subprocess.CalledProcessError):
                stderr = cause.stderr
                if isinstance(stderr, bytes):
                    stderr = stderr.decode("utf-8", errors="replace")
            # Fallback: walk the chain in case __cause__ was suppressed.
            if stderr is None:
                c = exc.__context__
                while c is not None:
                    if isinstance(c, subprocess.CalledProcessError) and c.stderr:
                        stderr = c.stderr
                        if isinstance(stderr, bytes):
                            stderr = stderr.decode("utf-8", errors="replace")
                        break
                    c = c.__context__
            print(
                f"[git-stderr] exit={getattr(cause, 'returncode', '?')}\n"
                f"{_sanitize(stderr) if stderr else '(no stderr captured)'}",
                flush=True,
            )
            raise

    GitRepository._clone_repo = patched


def _rss_mb() -> int | None:
    """Resident set size of the current process in MB, or None if unavailable."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) // 1024
    except Exception:
        return None
    return None


def _open_fds() -> int | None:
    try:
        return len(os.listdir("/proc/self/fd"))
    except Exception:
        return None


def snapshot(label: str) -> None:
    """Log /tmp usage, process RSS, sys.modules count, and fd count.

    Amith flagged a hypothesis that sys.modules / bytecode references may
    pin state across iterations even after TemporaryDirectory cleanup, so
    we track all three cumulative resources each iteration.
    """
    try:
        usage = shutil.disk_usage("/tmp")
        free_mb = usage.free // (1024 * 1024)
        used_mb = usage.used // (1024 * 1024)
        entries = len(os.listdir("/tmp"))
    except Exception as e:
        print(f"[{label}] /tmp snapshot failed: {e}", flush=True)
        return
    import sys as _sys

    rss = _rss_mb()
    fds = _open_fds()
    print(
        f"[{label}] tmp used={used_mb}MB free={free_mb}MB entries={entries} "
        f"rss={rss}MB sys.modules={len(_sys.modules)} open_fds={fds}",
        flush=True,
    )


def _redact_repo_for_log(repo: str) -> str:
    return _URL_AUTH_PATTERN.sub(r"\1", repo)


async def load_once(repo: str, entrypoint: str) -> str:
    """Run Flow.afrom_source; treat post-clone entrypoint failures as 'ok'
    because we only care whether git clone succeeded."""
    try:
        flow = await Flow.afrom_source(source=repo, entrypoint=entrypoint)
        return flow.name
    except RuntimeError as e:
        if "clone repository" in str(e):
            raise
        return f"(post-clone-load-error: {type(e).__name__})"
    except Exception as e:
        return f"(post-clone-load-error: {type(e).__name__})"


async def run_sequential(n: int, repo: str, entrypoint: str, log_snapshots: bool) -> int:
    successes = 0
    for i in range(n):
        if log_snapshots:
            snapshot(f"before_{i:02d}")
        t0 = time.monotonic()
        try:
            flow_name = await load_once(repo, entrypoint)
            successes += 1
            print(
                f"[{i:02d}] OK  ({time.monotonic() - t0:5.2f}s) flow={flow_name!r}",
                flush=True,
            )
        except Exception as e:
            tb = "".join(traceback.format_exception_only(type(e), e)).strip()
            print(
                f"[{i:02d}] FAIL ({time.monotonic() - t0:5.2f}s) {tb}",
                flush=True,
            )
        if log_snapshots:
            snapshot(f"after_{i:02d}")
    return successes


async def run_gather(n: int, repo: str, entrypoint: str) -> int:
    async def one(i: int) -> tuple[int, str | None]:
        try:
            name = await load_once(repo, entrypoint)
            return (i, None)
        except Exception as e:
            return (i, "".join(traceback.format_exception_only(type(e), e)).strip())

    print(f"gathering {n} concurrent afrom_source calls", flush=True)
    results = await asyncio.gather(*(one(i) for i in range(n)))
    successes = sum(1 for _, err in results if err is None)
    for i, err in results:
        if err is None:
            print(f"[{i:02d}] OK", flush=True)
        else:
            print(f"[{i:02d}] FAIL {err}", flush=True)
    return successes


async def main() -> None:
    patch_clone_repo_to_surface_stderr()

    repo = os.environ.get("REPO") or ""
    entrypoint = os.environ.get("ENTRYPOINT") or ""
    mode = os.environ.get("MODE", "sequential").lower()
    n = int(os.environ.get("N_ITERATIONS", "20"))
    log_snapshots = os.environ.get("SNAPSHOT_TMP", "1") == "1"

    if not repo or not entrypoint:
        print(
            "ERROR: set REPO and ENTRYPOINT env vars.\n"
            "  REPO       e.g. https://x-access-token:ghp_XXX@github.com/org/repo.git\n"
            "  ENTRYPOINT e.g. flows/my_flow.py:my_flow",
            flush=True,
        )
        sys.exit(2)

    print(f"python={sys.version}", flush=True)
    print(f"mode={mode} n={n} repo={_redact_repo_for_log(repo)}", flush=True)
    print(f"entrypoint={entrypoint} snapshot_tmp={log_snapshots}", flush=True)
    snapshot("start")

    if mode == "sequential":
        successes = await run_sequential(n, repo, entrypoint, log_snapshots)
    elif mode == "gather":
        successes = await run_gather(n, repo, entrypoint)
    else:
        print(f"unknown MODE={mode!r}", flush=True)
        sys.exit(2)

    print(f"\n=== summary: {successes}/{n} succeeded ===", flush=True)
    snapshot("end")
    if successes != n:
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
