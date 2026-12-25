"""Runtime SPI (ARCHITECTURE.md §16.4).

A runtime decides *where/how* a job is invoked (local process today; Azure Functions,
Docker or Kubernetes later). It never contains computation: every runtime turns a
``RunRequest`` into calls on the same ``Project`` core (ingest -> refresh -> verify), so
results, commit semantics and errors are identical across runtimes.

Extension: ``register_runtime("name", factory)`` with ``factory() -> Runtime``; the CLI
selects it with ``--runtime name``.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Protocol, runtime_checkable

from .errors import ConfigError


@dataclass(frozen=True)
class RunRequest:
    project: str = "."                      # project directory or deltaflow.yaml
    action: str = "run"                     # "ingest" | "run"
    mode: str = "incremental"               # run: "full" | "incremental"
    pipeline: str | None = None
    ingest: bool = True                     # run: ingest sources before refreshing
    strict: bool = False
    to_snapshot: int | None = None
    verify: bool = False
    confirm_mass_delete: tuple[str, ...] = field(default_factory=tuple)


@runtime_checkable
class Runtime(Protocol):
    name: str

    def invoke(self, request: RunRequest) -> dict[str, Any]:
        """Execute the request; return a JSON-serialisable report (raises DeltaFlowError)."""


class LocalRuntime:
    """In-process execution (CLI and Python SDK)."""
    name = "local"

    def invoke(self, request: RunRequest) -> dict[str, Any]:
        from .project import Project  # lazy: keep the SPI importable without the core
        project = Project.load(request.project)
        cmd = tuple(request.confirm_mass_delete)
        out: dict[str, Any] = {"runtime": self.name, "action": request.action}
        if request.action == "ingest":
            out["ingest"] = project.ingest(confirm_mass_delete=cmd)
            return out
        if request.action != "run":
            raise ConfigError(f"unknown runtime action {request.action!r}")
        if request.ingest:
            ing = project.ingest(confirm_mass_delete=cmd)
            out["ingest"] = {"snapshot_id": ing["snapshot_id"], "committed": ing["committed"]}
        runs = project.run(request.pipeline, request.mode, request.strict, request.to_snapshot)
        out["pipelines"] = {n: r.to_dict() for n, r in runs.items()}
        out["problems"] = project.verify_results(request.pipeline) if request.verify else []
        return out


_RUNTIMES: dict[str, Callable[[], Runtime]] = {"local": LocalRuntime}


def register_runtime(name: str, factory: Callable[[], Runtime]) -> None:
    if name in _RUNTIMES:
        raise ValueError(f"runtime {name!r} is already registered")
    _RUNTIMES[name] = factory


def runtime_names() -> list[str]:
    return sorted(_RUNTIMES)


def get_runtime(name: str = "local") -> Runtime:
    if name not in _RUNTIMES:
        raise ConfigError(f"unknown runtime {name!r}; available: {', '.join(runtime_names())}")
    return _RUNTIMES[name]()
