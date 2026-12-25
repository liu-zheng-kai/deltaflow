"""Local filesystem StorageProvider.

Durability order (ARCHITECTURE.md §6.4): file data -> fsync file -> fsync dir.
``put_if_absent`` = write temp + fsync, ``os.link`` (atomic, fails if target
exists), fsync dir, remove temp, fsync dir.
"""
from __future__ import annotations

import os
import uuid
from pathlib import Path, PurePosixPath

from .base import FileInfo


def _fsync_dir(d: Path) -> None:
    fd = os.open(d, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class LocalStorageProvider:
    def __init__(self, root: str | os.PathLike):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)

    # -- helpers -----------------------------------------------------------
    def _abs(self, path: str) -> Path:
        p = PurePosixPath(path)
        if not path or p.is_absolute() or ".." in p.parts or str(p) == "." or "\x00" in path:
            raise ValueError(f"invalid storage path: {path!r}")
        full = self.root.joinpath(*p.parts)
        # Follow any symlinks (including dangling ones) and require the result to stay under root.
        if not full.resolve(strict=False).is_relative_to(self.root):
            raise ValueError(f"storage path escapes root via symlink: {path!r}")
        return full

    def _ensure_dir(self, d: Path) -> None:
        if d.is_dir():
            return
        missing = []
        cur = d
        while not cur.exists():
            missing.append(cur)
            cur = cur.parent
        d.mkdir(parents=True, exist_ok=True)
        for m in reversed(missing):
            _fsync_dir(m.parent)

    @staticmethod
    def _write_fsync(target: Path, data: bytes) -> None:
        with open(target, "xb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())

    # -- SPI ---------------------------------------------------------------
    def write_new(self, path: str, data: bytes) -> None:
        target = self._abs(path)
        self._ensure_dir(target.parent)
        self._write_fsync(target, data)
        _fsync_dir(target.parent)

    def put_if_absent(self, path: str, data: bytes) -> bool:
        target = self._abs(path)
        self._ensure_dir(target.parent)
        tmp = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
        self._write_fsync(tmp, data)
        try:
            os.link(tmp, target)
        except FileExistsError:
            tmp.unlink(missing_ok=True)
            return False
        _fsync_dir(target.parent)
        tmp.unlink(missing_ok=True)
        _fsync_dir(target.parent)
        return True

    def read_bytes(self, path: str) -> bytes:
        return self._abs(path).read_bytes()

    def exists(self, path: str) -> bool:
        return self._abs(path).exists()

    def list(self, prefix: str = "") -> list[FileInfo]:
        base = self.root if prefix in ("", ".") else self._abs(prefix)
        if not base.exists():
            return []
        out = []
        for dirpath, _dirs, files in os.walk(base):  # does not descend into symlinked dirs
            for name in files:
                if name.startswith("."):
                    continue  # temp files / hidden
                full = Path(dirpath) / name
                if not full.resolve().is_relative_to(self.root):
                    continue  # symlink pointing outside root

                st = full.stat()
                out.append(FileInfo(full.relative_to(self.root).as_posix(), st.st_size, st.st_mtime))
        return sorted(out, key=lambda f: f.path)

    def delete(self, path: str) -> None:
        target = self._abs(path)
        target.unlink()
        _fsync_dir(target.parent)

    def open_input(self, path: str):
        import pyarrow as pa

        return pa.OSFile(str(self._abs(path)), "r")

    def local_path(self, path: str) -> str | None:
        return str(self._abs(path))
