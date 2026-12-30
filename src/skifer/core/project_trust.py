"""Git and filesystem checks for project inputs."""

import os
from pathlib import Path
import stat
import subprocess


WORKSPACE_ROOT = Path("/Workspace")


def tracked_files(root: Path, *pathspecs: str, literal: bool = False) -> bytes:
    """Read the index without executing hooks or fetching missing sparse trees."""
    result = subprocess.run(
        [
            "git", "-c", "core.fsmonitor=false", "-c", f"core.hooksPath={os.devnull}",
            *(["--literal-pathspecs"] if literal else []),
            "-C", str(root), "ls-files", "-z", "--", *pathspecs,
        ],
        env={
            **os.environ,
            "LC_ALL": "C",
            # A promisor remote can specify its own upload-pack command.
            "GIT_ALLOW_PROTOCOL": "",
            "GIT_NO_LAZY_FETCH": "1",
            "GIT_OPTIONAL_LOCKS": "0",
            "GIT_TERMINAL_PROMPT": "0",
        },
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=True,
        timeout=3,
    )
    # Git can exit 0 with a partial list when a sparse tree is missing.
    if any(line.startswith(b"error:") for line in result.stderr.splitlines()):
        raise subprocess.SubprocessError("git ls-files returned an incomplete list")
    return result.stdout


def untrusted_reason(path: Path) -> str | None:
    """Check the target's owner and write permissions, following symlinks."""
    if not hasattr(os, "getuid"):
        return None
    try:
        if "DATABRICKS_RUNTIME_VERSION" in os.environ and WORKSPACE_ROOT in path.resolve().parents:
            # Its mode bits are synthetic, but everyone can write to folders such as Shared.
            if path.resolve().parent == WORKSPACE_ROOT:
                return "is a top-level workspace folder shared between users"
            return None
        info = os.stat(path)
        if info.st_uid not in (os.geteuid(), 0):
            return "is owned by another user"
        if info.st_mode & stat.S_IWOTH:
            return "is writable by other users"
        if info.st_mode & stat.S_IWGRP:
            import grp
            import pwd

            owner = pwd.getpwuid(info.st_uid)
            group = grp.getgrgid(info.st_gid)
            if (info.st_gid != owner.pw_gid or group.gr_name != owner.pw_name
                    or any(member != owner.pw_name for member in group.gr_mem)
                    # gr_mem omits accounts that have this group as their primary one.
                    or any(user.pw_gid == info.st_gid and user.pw_uid != info.st_uid
                           for user in pwd.getpwall())):
                return "is writable by other users"
    except KeyError:
        return "is writable by other users"
    except (OSError, RuntimeError):
        return "cannot be inspected"
    return None
