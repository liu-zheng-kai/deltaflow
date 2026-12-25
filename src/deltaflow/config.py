"""YAML configuration model and validation (ARCHITECTURE.md §5).

All errors are collected and raised together as one ConfigError.
Identifiers (tables, columns, pipelines, aliases) must be lower-case
``[a-z_][a-z0-9_]*`` so they survive SQL identifier normalization unchanged.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

import yaml

from .errors import ConfigError
from .types import canonical_type, is_float, is_storage_type

IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")
_DURATION = re.compile(r"^(\d+)(ms|s|m|h|d)$")
_UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400}

TOP_KEYS = {"version", "project", "state", "engine", "tables", "relationships", "pipelines"}
TABLE_KEYS = {"primary_key", "schema", "source", "change_tracking", "delete_detection", "cluster_by"}
SOURCE_KEYS = {"type", "path", "options"}
CT_KEYS = {"mode", "column", "lookback", "sequence_column", "safety_lag", "on_conflict", "stale_rows", "null_ts"}
DD_KEYS = {"mode", "every_n_batches", "max_delete_ratio", "allow_mass_delete", "column", "deleted_values"}
PIPE_KEYS = {"sql", "result_key", "partition_by", "incremental", "sinks"}
STATE_KEYS = {"storage", "retention", "compaction"}
ENGINE_KEYS = {"duckdb", "temp_dir"}


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects duplicate mapping keys (merge keys ``<<`` excluded)."""


def _construct_unique_mapping(loader, node, deep=False):
    seen = set()
    for key_node, _ in node.value:
        if key_node.tag == "tag:yaml.org,2002:merge":
            continue
        key = loader.construct_object(key_node, deep=True)
        try:
            dup = key in seen
        except TypeError:
            raise yaml.constructor.ConstructorError(
                None, None, f"unhashable mapping key {key!r}", key_node.start_mark) from None
        if dup:
            raise yaml.constructor.ConstructorError(
                None, None, f"duplicate key {key!r}", key_node.start_mark)
        seen.add(key)
    return yaml.SafeLoader.construct_mapping(loader, node, deep)


_UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping)


def _num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _relpath(errs: list, v: Any, where: str) -> str | None:
    """A non-empty relative path that cannot leave the project directory."""
    if not isinstance(v, str) or not v.strip() or "\x00" in v:
        errs.append(f"{where}: must be a non-empty path string")
        return None
    pp = PurePosixPath(v.replace("\\", "/"))
    if pp.is_absolute() or PureWindowsPath(v).drive or ".." in pp.parts:
        errs.append(f"{where}: {v!r} must be a relative path inside the project (no absolute paths or '..')")
        return None
    return v


def parse_duration(value: Any) -> float:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0:
        return float(value)
    m = _DURATION.match(str(value).strip())
    if not m:
        raise ValueError(f"invalid duration {value!r} (use e.g. 0s, 10m, 1h)")
    return int(m.group(1)) * _UNITS[m.group(2)]


@dataclass
class TableConfig:
    name: str
    primary_key: list[str]
    schema: dict[str, str]
    source: dict[str, Any]
    change_tracking: dict[str, Any]
    delete_detection: dict[str, Any]
    cluster_by: list[str]


@dataclass
class Relationship:
    from_table: str
    from_columns: list[str]
    to_table: str
    to_columns: list[str]
    cardinality: str


@dataclass
class PipelineConfig:
    name: str
    sql_path: Path
    sql: str
    result_key: list[str]
    partition_by: list[tuple[str, str]] | None
    fallback: str = "full"
    max_affected_ratio: float = 0.2
    sinks: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class ProjectConfig:
    path: Path
    project: str
    state: dict[str, Any]
    engine: dict[str, Any]
    tables: dict[str, TableConfig]
    relationships: list[Relationship]
    pipelines: dict[str, PipelineConfig]

    @property
    def root(self) -> Path:
        return self.path.parent

    @property
    def state_path(self) -> Path:
        return self.root / self.state["storage"]["path"]


class _Errors(list):
    def keys(self, obj: dict, allowed: set[str], where: str) -> None:
        for k in obj:
            if k not in allowed:
                self.append(f"{where}: unknown key {k!r}")

    def strlist(self, v: Any, where: str, required: bool = True) -> list[str]:
        if v is None:
            if required:
                self.append(f"{where}: required")
            return []
        if isinstance(v, str):
            v = [v]
        if not isinstance(v, list) or not all(isinstance(x, str) for x in v) or (required and not v):
            self.append(f"{where}: must be a non-empty list of strings")
            return []
        if len(set(v)) != len(v):
            self.append(f"{where}: duplicate entries")
        return list(v)

    def mapping(self, v: Any, where: str) -> dict:
        if v is None:
            return {}
        if not isinstance(v, dict):
            self.append(f"{where}: must be a mapping")
            return {}
        return v


def _ident(errs: _Errors, name: Any, where: str) -> bool:
    if not isinstance(name, str) or not IDENT.match(name):
        errs.append(f"{where}: invalid identifier {name!r} (use lower-case [a-z_][a-z0-9_]*)")
        return False
    return True


def _table(errs: _Errors, name: str, t: Any) -> TableConfig | None:
    w = f"tables.{name}"
    if not _ident(errs, name, w):
        return None
    if not isinstance(t, dict):
        errs.append(f"{w}: must be a mapping")
        return None
    errs.keys(t, TABLE_KEYS, w)
    schema: dict[str, str] = {}
    raw_schema = t.get("schema")
    if not isinstance(raw_schema, dict) or not raw_schema:
        errs.append(f"{w}.schema: required non-empty mapping column -> type")
    else:
        for col, ty in raw_schema.items():
            if not _ident(errs, col, f"{w}.schema"):
                continue
            if col.startswith("__"):
                errs.append(f"{w}.schema: column {col!r} uses the reserved '__' prefix (internal metadata)")
                continue
            try:
                schema[col] = canonical_type(str(ty))
            except ValueError as e:
                errs.append(f"{w}.schema.{col}: {e}")
                continue
            if not is_storage_type(schema[col]):
                errs.append(f"{w}.schema.{col}: type {schema[col]} is not supported (no verified exact "
                            f"Parquet roundtrip; see ARCHITECTURE.md §13)")

    def cols_exist(cols: list[str], where: str) -> None:
        for c in cols:
            if schema and c not in schema:
                errs.append(f"{where}: column {c!r} not in schema")

    pk = errs.strlist(t.get("primary_key"), f"{w}.primary_key")
    cols_exist(pk, f"{w}.primary_key")
    for c in pk:
        if c in schema and is_float(schema[c]):
            errs.append(f"{w}.primary_key: column {c!r} has floating type {schema[c]}")
    cluster_by = errs.strlist(t.get("cluster_by"), f"{w}.cluster_by", required=False) or list(pk)
    cols_exist(cluster_by, f"{w}.cluster_by")

    source = errs.mapping(t.get("source"), f"{w}.source")
    if source:
        errs.keys(source, SOURCE_KEYS, f"{w}.source")
        if source.get("type") not in ("parquet", "csv"):
            errs.append(f"{w}.source.type: must be 'parquet' or 'csv'")
        _relpath(errs, source.get("path"), f"{w}.source.path")
        if source.get("options") is not None and not isinstance(source.get("options"), dict):
            errs.append(f"{w}.source.options: must be a mapping")

    ct = dict(errs.mapping(t.get("change_tracking"), f"{w}.change_tracking") or {"mode": "full_snapshot"})
    errs.keys(ct, CT_KEYS, f"{w}.change_tracking")
    mode = ct.get("mode")
    if mode == "timestamp":
        col = ct.get("column")
        if not isinstance(col, str):
            errs.append(f"{w}.change_tracking.column: required for mode 'timestamp'")
        else:
            cols_exist([col], f"{w}.change_tracking.column")
            ty = schema.get(col, "TIMESTAMP")
            if not (ty.startswith("TIMESTAMP") or ty == "DATE"):
                errs.append(f"{w}.change_tracking.column: {col!r} must be TIMESTAMP[ WITH TIME ZONE] or DATE, got {ty}")
        if ct.get("sequence_column") is not None:
            cols_exist([str(ct["sequence_column"])], f"{w}.change_tracking.sequence_column")
        for k, d in (("lookback", "0s"), ("safety_lag", "0s")):
            try:
                ct[k] = parse_duration(ct.get(k, d))
            except ValueError as e:
                errs.append(f"{w}.change_tracking.{k}: {e}")
        ct.setdefault("sequence_column", None)
        if ct.setdefault("on_conflict", "error") != "error":
            errs.append(f"{w}.change_tracking.on_conflict: only 'error' is supported")
        if ct.setdefault("stale_rows", "ignore") not in ("ignore", "error"):
            errs.append(f"{w}.change_tracking.stale_rows: must be 'ignore' or 'error'")
        if ct.setdefault("null_ts", "error") != "error":
            errs.append(f"{w}.change_tracking.null_ts: only 'error' is supported")
    elif mode != "full_snapshot":
        errs.append(f"{w}.change_tracking.mode: must be 'timestamp' or 'full_snapshot'")

    dd = dict(errs.mapping(t.get("delete_detection"), f"{w}.delete_detection") or {"mode": "none"})
    errs.keys(dd, DD_KEYS, f"{w}.delete_detection")
    dmode = dd.get("mode")
    if dmode == "full_key_reconcile":
        n = dd.setdefault("every_n_batches", 1)
        if not isinstance(n, int) or isinstance(n, bool) or n < 1:
            errs.append(f"{w}.delete_detection.every_n_batches: must be an integer >= 1")
        r = dd.setdefault("max_delete_ratio", 0.2)
        if not isinstance(r, (int, float)) or isinstance(r, bool) or not 0 <= r <= 1:
            errs.append(f"{w}.delete_detection.max_delete_ratio: must be within [0, 1]")
        if not isinstance(dd.setdefault("allow_mass_delete", False), bool):
            errs.append(f"{w}.delete_detection.allow_mass_delete: must be boolean")
    elif dmode == "soft_delete":
        col = dd.get("column")
        if not isinstance(col, str):
            errs.append(f"{w}.delete_detection.column: required for soft_delete")
        else:
            cols_exist([col], f"{w}.delete_detection.column")
        if not isinstance(dd.get("deleted_values"), list) or not dd.get("deleted_values"):
            errs.append(f"{w}.delete_detection.deleted_values: required non-empty list")
    elif dmode != "none":
        errs.append(f"{w}.delete_detection.mode: must be none, soft_delete or full_key_reconcile")
    return TableConfig(name, pk, schema, source, ct, dd, cluster_by)


def _colref(errs: _Errors, v: Any, where: str, tables: dict[str, TableConfig]):
    items = [v] if isinstance(v, str) else v
    if not isinstance(items, list) or not items or not all(isinstance(x, str) for x in items):
        errs.append(f"{where}: must be 'table.column' or a list of them")
        return None, []
    tabs, cols = set(), []
    for it in items:
        if it.count(".") != 1:
            errs.append(f"{where}: {it!r} is not 'table.column'")
            return None, []
        t, c = it.split(".")
        tabs.add(t)
        cols.append(c)
    if len(tabs) != 1:
        errs.append(f"{where}: all columns must belong to one table")
        return None, []
    t = tabs.pop()
    if t not in tables:
        errs.append(f"{where}: unknown table {t!r}")
        return None, []
    for c in cols:
        if c not in tables[t].schema:
            errs.append(f"{where}: unknown column {t}.{c}")
    return t, cols


def _pipeline(errs: _Errors, name: str, p: Any, base: Path) -> PipelineConfig | None:
    w = f"pipelines.{name}"
    if not _ident(errs, name, w):
        return None
    if not isinstance(p, dict):
        errs.append(f"{w}: must be a mapping")
        return None
    errs.keys(p, PIPE_KEYS, w)
    sql_text, sql_path = "", base
    if _relpath(errs, p.get("sql"), f"{w}.sql") is not None:
        sql_path = (base / p["sql"]).resolve()
        if not sql_path.is_relative_to(base.resolve()):
            errs.append(f"{w}.sql: resolves outside the project directory: {sql_path}")
        elif not sql_path.is_file():
            errs.append(f"{w}.sql: file not found: {sql_path}")
        else:
            try:
                sql_text = sql_path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as e:
                errs.append(f"{w}.sql: cannot read file: {e}")
            if sql_path.is_file() and not sql_text.strip():
                errs.append(f"{w}.sql: file is empty")
    rk = errs.strlist(p.get("result_key"), f"{w}.result_key")
    partition_by = None
    if p.get("partition_by") is not None:
        partition_by = []
        for item in errs.strlist(p.get("partition_by"), f"{w}.partition_by"):
            parts = item.split(".")
            if len(parts) != 2 or not all(IDENT.match(x) for x in parts):
                errs.append(f"{w}.partition_by: {item!r} must be 'alias.column'")
            else:
                partition_by.append((parts[0], parts[1]))
    inc = errs.mapping(p.get("incremental"), f"{w}.incremental")
    errs.keys(inc, {"fallback", "max_affected_ratio"}, f"{w}.incremental")
    fallback = inc.get("fallback", "full")
    if fallback not in ("full", "error"):
        errs.append(f"{w}.incremental.fallback: must be 'full' or 'error'")
    ratio = inc.get("max_affected_ratio", 0.2)
    if not _num(ratio) or not 0 < ratio <= 1:
        errs.append(f"{w}.incremental.max_affected_ratio: must be a number within (0, 1]")
        ratio = 0.2
    for k in rk:
        _ident(errs, k, f"{w}.result_key")
    sinks = p.get("sinks") or []
    if not isinstance(sinks, list):
        errs.append(f"{w}.sinks: must be a list")
        sinks = []
    for i, s in enumerate(sinks):
        if not isinstance(s, dict):
            errs.append(f"{w}.sinks[{i}]: must be a mapping")
            continue
        errs.keys(s, {"type", "path"}, f"{w}.sinks[{i}]")
        from .connectors.sinks import sink_types  # lazy: connectors import this module
        if s.get("type") not in sink_types():
            errs.append(f"{w}.sinks[{i}].type: must be one of {', '.join(sink_types())}")
        _relpath(errs, s.get("path"), f"{w}.sinks[{i}].path")
    return PipelineConfig(name, sql_path, sql_text, rk, partition_by, fallback, float(ratio), sinks)


def load_config(path: str | Path) -> ProjectConfig:
    path = Path(path)
    if path.is_dir():
        path = path / "deltaflow.yaml"
    if not path.is_file():
        raise ConfigError(f"config file not found: {path}")
    try:
        raw = yaml.load(path.read_text(encoding="utf-8"), Loader=_UniqueKeyLoader)  # noqa: S506 - SafeLoader subclass
    except yaml.YAMLError as e:
        raise ConfigError(f"invalid YAML in {path}: {e}") from None
    except (OSError, UnicodeDecodeError) as e:
        raise ConfigError(f"cannot read {path}: {e}") from None
    if not isinstance(raw, dict):
        raise ConfigError(f"{path}: top level must be a mapping")
    try:
        return _build(path, raw)
    except ConfigError:
        raise
    except (TypeError, ValueError, AttributeError, KeyError) as e:  # defensive: never leak raw exceptions
        raise ConfigError(f"{path}: invalid configuration value: {e}") from None


def _build(path: Path, raw: dict) -> ProjectConfig:
    errs = _Errors()
    errs.keys(raw, TOP_KEYS, "<root>")
    if not (_int(raw.get("version")) and raw.get("version") == 1):
        errs.append("version: must be 1")
    project = raw.get("project")
    if not isinstance(project, str) or not project:
        errs.append("project: required string")

    state = errs.mapping(raw.get("state"), "state")
    errs.keys(state, STATE_KEYS, "state")
    storage = dict(errs.mapping(state.get("storage"), "state.storage"))
    storage.setdefault("type", "local")
    storage.setdefault("path", ".deltaflow/state")
    errs.keys(storage, {"type", "path"}, "state.storage")
    if storage["type"] != "local":
        errs.append("state.storage.type: only 'local' is supported in this version")
    _relpath(errs, storage["path"], "state.storage.path")
    rules = {
        "retention": {"min_snapshots": ("int", 1), "protect_consumers": ("bool", None),
                      "max_consumer_lag_snapshots": ("int", 0)},
        "compaction": {"max_delta_segments": ("int", 1), "max_delta_ratio": ("ratio", None),
                       "target_file_rows": ("int", 1), "row_group_rows": ("int", 1)},
    }
    for sect, spec in rules.items():
        section = errs.mapping(state.get(sect), f"state.{sect}")
        errs.keys(section, set(spec), f"state.{sect}")
        for k, v in section.items():
            kind, lo = spec.get(k, (None, None))
            if kind == "int" and not (_int(v) and v >= lo):
                errs.append(f"state.{sect}.{k}: must be an integer >= {lo}")
            elif kind == "bool" and not isinstance(v, bool):
                errs.append(f"state.{sect}.{k}: must be a boolean")
            elif kind == "ratio" and not (_num(v) and 0 < v <= 1):
                errs.append(f"state.{sect}.{k}: must be a number within (0, 1]")
    state = {**state, "storage": storage}

    engine = errs.mapping(raw.get("engine"), "engine")
    errs.keys(engine, ENGINE_KEYS, "engine")
    duck = errs.mapping(engine.get("duckdb"), "engine.duckdb")
    errs.keys(duck, {"memory_limit", "threads"}, "engine.duckdb")
    if "memory_limit" in duck and (not isinstance(duck["memory_limit"], str) or not duck["memory_limit"].strip()):
        errs.append("engine.duckdb.memory_limit: must be a string such as '2GB'")
    if "threads" in duck and (not _int(duck["threads"]) or duck["threads"] < 1):
        errs.append("engine.duckdb.threads: must be an integer >= 1")
    if "temp_dir" in engine:
        _relpath(errs, engine["temp_dir"], "engine.temp_dir")

    tables: dict[str, TableConfig] = {}
    raw_tables = errs.mapping(raw.get("tables"), "tables")
    if not raw_tables:
        errs.append("tables: at least one table is required")
    for name, t in raw_tables.items():
        tc = _table(errs, name, t)
        if tc is not None:
            tables[name] = tc

    rels: list[Relationship] = []
    raw_rels = raw.get("relationships") or []
    if not isinstance(raw_rels, list):
        errs.append("relationships: must be a list")
        raw_rels = []
    for i, r in enumerate(raw_rels):
        w = f"relationships[{i}]"
        if not isinstance(r, dict):
            errs.append(f"{w}: must be a mapping")
            continue
        errs.keys(r, {"from", "to", "cardinality"}, w)
        ft, fc = _colref(errs, r.get("from"), f"{w}.from", tables)
        tt, tc_ = _colref(errs, r.get("to"), f"{w}.to", tables)
        card = r.get("cardinality", "many_to_one")
        if card not in ("many_to_one", "one_to_one", "one_to_many"):
            errs.append(f"{w}.cardinality: must be many_to_one, one_to_one or one_to_many")
        if ft and tt:
            if len(fc) != len(tc_):
                errs.append(f"{w}: from/to column counts differ")
            else:
                rels.append(Relationship(ft, fc, tt, tc_, card))

    pipelines: dict[str, PipelineConfig] = {}
    for name, p in errs.mapping(raw.get("pipelines"), "pipelines").items():
        pc = _pipeline(errs, name, p, path.parent)
        if pc is not None:
            pipelines[name] = pc
    # sink files are named by commit id only: two sinks sharing a directory would collide
    sink_dirs: dict[str, str] = {}
    for name, pc in pipelines.items():
        for i, s in enumerate(pc.sinks):
            if isinstance(s.get("path"), str):
                d = str((path.parent / s["path"]).resolve())
                if d in sink_dirs:
                    errs.append(f"pipelines.{name}.sinks[{i}].path: same target directory as {sink_dirs[d]}")
                sink_dirs.setdefault(d, f"pipelines.{name}.sinks[{i}]")

    if errs:
        raise ConfigError(list(errs))
    return ProjectConfig(path.resolve(), project, state, engine, tables, rels, pipelines)
