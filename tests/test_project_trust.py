"""Trust decisions for auto-discovered project inputs."""

import os
from types import SimpleNamespace

import pytest


def test_foreign_owner_and_missing_file(tmp_path, monkeypatch):
    from skifer.core.project_trust import untrusted_reason

    assert untrusted_reason(tmp_path / "missing") == "cannot be inspected"
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setattr(os, "geteuid", lambda: 123)
    with monkeypatch.context() as patch:
        patch.setattr(os, "stat", lambda path: SimpleNamespace(st_uid=456))
        reason = untrusted_reason(tmp_path)
    assert reason == "is owned by another user"
    monkeypatch.delattr(os, "getuid")
    assert untrusted_reason(tmp_path / "missing") is None


@pytest.mark.parametrize("gid,name,members,safe", [
    (42, "user", [], True),
    (42, "user", ["user"], True),
    (42, "user", ["other"], False),
    (42, "staff", [], False),
    (41, "user", [], False),
    (42, None, [], False),
])
def test_private_group(tmp_path, monkeypatch, gid, name, members, safe):
    import grp
    import pwd
    from skifer.core.project_trust import untrusted_reason

    def group(group_id):
        if name is None:
            raise KeyError(group_id)
        return SimpleNamespace(gr_name=name, gr_mem=members)

    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setattr(pwd, "getpwuid", lambda uid: SimpleNamespace(pw_name="user", pw_gid=42))
    monkeypatch.setattr(grp, "getgrgid", group)
    monkeypatch.setattr(pwd, "getpwall", lambda: accounts)
    accounts = [SimpleNamespace(pw_uid=0, pw_gid=42), SimpleNamespace(pw_uid=7, pw_gid=43)]
    info = SimpleNamespace(st_uid=0, st_gid=gid, st_mode=0o770)
    with monkeypatch.context() as patch:
        patch.setattr(os, "stat", lambda path: info)
        reason = untrusted_reason(tmp_path)
        accounts.append(SimpleNamespace(pw_uid=8, pw_gid=42))
        shared = untrusted_reason(tmp_path)
    assert reason == (None if safe else "is writable by other users")
    assert shared == "is writable by other users"


def test_workspace_requires_runtime_and_resolved_descendant(tmp_path, monkeypatch):
    from skifer.core import project_trust

    mount = tmp_path / "Workspace"
    mount.mkdir()
    shared = mount / "Shared"
    shared.mkdir()
    inside = shared / "project"
    inside.touch()
    outside = tmp_path / "outside"
    outside.touch()
    link = mount / "link"
    link.symlink_to(outside)
    for path in (mount, inside, outside):
        path.chmod(0o1777)
    monkeypatch.setattr(project_trust, "WORKSPACE_ROOT", mount)
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    assert project_trust.untrusted_reason(inside) == "is writable by other users"
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "test")
    assert project_trust.untrusted_reason(inside) is None
    assert "shared between users" in project_trust.untrusted_reason(shared)
    assert project_trust.untrusted_reason(mount) == "is writable by other users"
    assert project_trust.untrusted_reason(link) == "is writable by other users"


def test_partial_git_listing_is_refused(tmp_path, monkeypatch):
    import subprocess
    from skifer.core.project_trust import tracked_files

    def run(command, **options):
        assert options["env"]["LC_ALL"] == "C"
        return subprocess.CompletedProcess(command, 0, b"config.yaml\0", stderr)

    monkeypatch.setattr(subprocess, "run", run)
    stderr = b"hint: expanding\nerror: Could not read 0e55c02\n"
    with pytest.raises(subprocess.SubprocessError):
        tracked_files(tmp_path, ".")
    stderr = b"hint: expanding\n"
    assert tracked_files(tmp_path, ".") == b"config.yaml\0"
