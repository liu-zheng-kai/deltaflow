"""StorageProvider SPI (ARCHITECTURE.md §16.1)."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class FileInfo:
    path: str      # relative, '/'-separated
    size: int
    mtime: float


@runtime_checkable
class StorageProvider(Protocol):
    def write_new(self, path: str, data: bytes) -> None:
        """Create a new durable file; fail if it already exists."""

    def put_if_absent(self, path: str, data: bytes) -> bool:
        """Atomically publish ``data`` at ``path``; False if ``path`` already exists."""

    def read_bytes(self, path: str) -> bytes: ...

    def exists(self, path: str) -> bool: ...

    def list(self, prefix: str = "") -> list[FileInfo]: ...

    def delete(self, path: str) -> None: ...

    def open_input(self, path: str) -> Any:
        """Random-access binary input (pyarrow NativeFile)."""

    def local_path(self, path: str) -> str | None: ...
