"""`deltaflow init`: copy an example project template.

All targets are checked before anything is written. Files are first staged in a
hidden directory inside the target and then moved into place; if any move
fails, files created by this run are removed again (no partial project).
"""
from __future__ import annotations

import os
import shutil
import tempfile
from importlib import resources
from pathlib import Path

from .errors import ConfigError

EXAMPLES = ("insurance",)


def _template_dir(example: str) -> Path:
    packaged = resources.files("deltaflow") / "templates" / example
    if packaged.is_dir():
        return Path(str(packaged))
    repo = Path(__file__).resolve().parents[2] / "examples" / example  # source / editable install
    if repo.is_dir():
        return repo
    raise ConfigError(f"example template {example!r} not found")


def init_project(target: str | Path, example: str = "insurance", force: bool = False) -> list[str]:
    if example not in EXAMPLES:
        raise ConfigError(f"unknown example {example!r}; available: {', '.join(EXAMPLES)}")
    target = Path(target)
    if target.exists() and not target.is_dir():
        raise ConfigError(f"{target} exists and is not a directory")
    src = _template_dir(example)
    rels = sorted(p.relative_to(src) for p in src.rglob("*")
                  if p.is_file() and "__pycache__" not in p.parts)

    # 1. pre-check every destination
    root = target.resolve()
    conflicts, invalid = [], []
    for rel in rels:
        dest = target / rel
        if not dest.resolve().is_relative_to(root):
            invalid.append(rel.as_posix())
        elif dest.is_dir() or any(par.exists() and not par.is_dir() for par in (target / rel).parents):
            invalid.append(rel.as_posix())
        elif dest.exists() or dest.is_symlink():
            conflicts.append(rel.as_posix())
    if invalid:
        raise ConfigError(f"cannot create template files (path blocked or escapes target): {invalid}")
    if conflicts and not force:
        raise ConfigError(f"files already exist in {target}: {conflicts} (use --force to overwrite)")

    # 2. stage, 3. move into place with rollback of newly created files
    target.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".deltaflow-init-", dir=target))
    created_files: list[Path] = []
    created_dirs: list[Path] = []
    try:
        for rel in rels:
            (staging / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src / rel, staging / rel)
        for rel in rels:
            dest = target / rel
            for par in reversed(dest.relative_to(target).parents[:-1] if len(rel.parts) > 1 else []):
                d = target / par
                if not d.exists():
                    d.mkdir()
                    created_dirs.append(d)
            if force:
                existed = dest.exists()
                os.replace(staging / rel, dest)
                if not existed:
                    created_files.append(dest)
            else:
                try:  # atomic no-overwrite publish: fails if dest appeared concurrently
                    os.link(staging / rel, dest)
                except FileExistsError:
                    raise ConfigError(f"{dest} was created concurrently; init aborted and rolled back") from None
                created_files.append(dest)
    except BaseException:
        for f in created_files:
            f.unlink(missing_ok=True)
        for d in reversed(created_dirs):
            try:
                d.rmdir()
            except OSError:
                pass
        raise
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return [r.as_posix() for r in rels]
