"""Git checks for project inputs."""

import os
from pathlib import Path
import subprocess


def tracked_files(root: Path, *pathspecs: str, literal: bool = False) -> bytes:
    """Read the index without executing hooks or fetching missing sparse trees."""
    return subprocess.run(
        [
            "git", "-c", "core.fsmonitor=false", "-c", f"core.hooksPath={os.devnull}",
            *(["--literal-pathspecs"] if literal else []),
            "-C", str(root), "ls-files", "-z", "--", *pathspecs,
        ],
        env={
            **os.environ,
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
    ).stdout
