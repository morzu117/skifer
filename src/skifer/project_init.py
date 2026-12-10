"""Install and refresh the wheel's starter project after a read-only preflight."""

import hashlib
import json
from importlib.resources import files
from pathlib import Path
from tempfile import NamedTemporaryFile

import yaml

from skifer.authoring import AGENT_BLOCKS, pipeline_schema_json

MANIFEST = ".skifer/init.json"
SETTINGS = ".vscode/settings.json"
SCHEMA = ".skifer/pipeline.schema.json"
GLOB = "schemas/**/*.yaml"
BEGIN = b"<!-- skifer:begin -->"
END = b"<!-- skifer:end -->"


class InitConflict(ValueError):
    """The named project path needs human attention before initialization."""


def _digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def _json_bytes(value: dict) -> bytes:
    return (json.dumps(value, indent=2, ensure_ascii=False, sort_keys=True) + "\n").encode()


def _mapping(content: bytes, path: str) -> dict:
    try:
        value = json.loads(content)
    except (ValueError, UnicodeError):
        raise InitConflict(path) from None
    if not isinstance(value, dict):
        raise InitConflict(path)
    return value


def _read(root: Path, name: str) -> bytes | None:
    path = root / name
    for parent in path.parents:
        if parent == root:
            break
        if parent.is_symlink() or (parent.exists() and not parent.is_dir()):
            raise InitConflict(str(parent))
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise InitConflict(name)
    return path.read_bytes() if path.exists() else None


def _instructions(name, old, block, previous):
    content = old or b""
    if BEGIN not in content and END not in content and previous is None:
        separator = b"\n" if content and not content.endswith(b"\n") else b""
        return content + separator + block + b"\n"
    if content.count(BEGIN) != 1 or content.count(END) != 1:
        raise InitConflict(name)
    first, last = content.index(BEGIN), content.index(END)
    current = content[first:last + len(END)]
    if last < first or _digest(current) != (previous or _digest(block)):
        raise InitConflict(name)
    return content[:first] + block + content[last + len(END):]


def _editor(old, installed):
    settings = _mapping(old, SETTINGS) if old is not None else {}
    schemas = settings.setdefault("yaml.schemas", {})
    if not isinstance(schemas, dict):
        raise InitConflict(SETTINGS)
    key = "./" + SCHEMA
    if schemas.get(key) in (GLOB, [GLOB]):
        return old
    if key in schemas or installed:
        raise InitConflict(SETTINGS)
    schemas[key] = GLOB
    return _json_bytes(settings)


def _replace(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temp = Path(handle.name)
    try:
        temp.write_bytes(content)
        if path.exists():
            temp.chmod(path.stat().st_mode)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def init_project(root: Path, *, update: bool = False) -> None:
    """Plan all merges before creating directories or replacing any file."""
    root = root.absolute()
    if root.is_symlink() or (root.exists() and not root.is_dir()):
        raise InitConflict(str(root))
    manifest = _read(root, MANIFEST)
    previous = {}
    if manifest is not None:
        state = _mapping(manifest, MANIFEST)
        previous = state.get("sha256")
        if state.get("version") != 1 or not isinstance(previous, dict):
            raise InitConflict(MANIFEST)
        if not update:
            return
    elif root.exists() and any(root.iterdir()) and not update:
        raise InitConflict(f"{root} is nonempty (use --update to adopt it)")

    kit = files("skifer.authoring")
    starter = kit.joinpath("starter")
    desired = {
        "config.yaml": starter.joinpath("config.yaml").read_bytes(),
        "starter_data/orders.csv": starter.joinpath("orders.csv").read_bytes(),
        "schemas/bronze/orders.yaml": starter.joinpath("bronze.yaml").read_bytes(),
        "starter_spark.py": starter.joinpath("starter_spark.py.tmpl").read_bytes(),
        "schemas/silver/orders.yaml": starter.joinpath("orders.yaml").read_bytes(),
        "orders.ipynb": starter.joinpath("orders.ipynb").read_bytes(),
        "starter_duckdb.py": starter.joinpath("starter_duckdb.py.tmpl").read_bytes(),
        ".env.template": starter.joinpath("env.template").read_bytes(),
        "GUIDE.md": kit.joinpath("GUIDE.md").read_bytes(),
        SCHEMA: pipeline_schema_json().encode(),
    }
    paths = [*desired, *AGENT_BLOCKS, SETTINGS, ".gitignore"]
    existing = {name: _read(root, name) for name in paths}
    hashes = {}
    for name, new in desired.items():
        old = existing[name]
        hashes[name] = _digest(new)
        if name in previous:
            if old is None or _digest(old) != previous[name]:
                raise InitConflict(name)
        elif old is not None and old != new:
            raise InitConflict(name)

    for name, resource in AGENT_BLOCKS.items():
        block = kit.joinpath(resource).read_bytes().rstrip(b"\n")
        desired[name] = _instructions(name, existing[name], block, previous.get(name))
        hashes[name] = _digest(block)

    desired[SETTINGS] = _editor(existing[SETTINGS], manifest is not None)
    ignore = existing[".gitignore"] or b""
    if b".env" not in ignore.splitlines():
        if manifest is not None:
            raise InitConflict(".gitignore")
        if ignore and not ignore.endswith(b"\n"):
            ignore += b"\n"
        ignore += b".env\n"
    desired[".gitignore"] = ignore
    providers = sorted(yaml.safe_load(desired["config.yaml"])["providers"])
    desired[MANIFEST] = _json_bytes({"version": 1, "sha256": hashes, "providers": providers})
    existing[MANIFEST] = manifest

    for name, content in desired.items():
        if existing[name] != content:
            _replace(root / name, content)
