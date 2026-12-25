# Implementation Notes（各阶段实现偏差与测试覆盖）

这些说明原先放在 README 中，现集中到本文件。设计见 [../ARCHITECTURE.md](../ARCHITECTURE.md)，限制汇总见 [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md)。

## Phase 3: CDC and shared state

SDK: `Project.ingest()`, `Project.inspect()`, `Project.maintain()`, and `Project.store()`, which returns a `StateStore` (`table_sql`, `net_changes_sql`, `commit_consumer`, `consumer_progress`).

Deviations from ARCHITECTURE.md:

- **No compaction yet.** Every changed batch appends one delta segment. `maintain --compact` exits with code 5.
- **CDC log and delta segment are separate files.** Segments carry the after image or tombstone together with `__seq` and `__op`.
- **Consumer progress lives in the state store** under `consumers/<name>/commit-K.json`; pipeline commits use the same mechanism.
- **Sources expose their complete content as SQL.** The timestamp window is applied inside DuckDB. The key set is read after the increment from the same files, so for file sources its as-of time is never earlier than the increment's upper bound U.
- **`null_ts` only allows `error`.** The timestamp column must be `TIMESTAMP`, `TIMESTAMP WITH TIME ZONE` or `DATE`. Watermarks are stored as DuckDB VARCHAR casts.
- **Mass-delete guard** applies to key reconciliation and to `full_snapshot` tables (`delete_detection.max_delete_ratio`, default 0.2).
- **Pins are diagnostic only.** Offline GC refuses to run while unexpired pins exist.
- **Expiry always keeps the latest snapshot.** `retention.min_snapshots` must be an integer >= 1.
- **Missing source files are an error, not an empty table** (exit 4, no deletions inferred). An empty table is a valid zero-row Parquet file or a header-only CSV.
- **`every_n_batches` > 1 persists its counter** in each snapshot, so an ingest without data changes still commits a metadata-only snapshot. With the default of 1, repeated ingests of unchanged input commit nothing.
- **Every configured table needs a source.**
- **Tables removed from the config are carried over unchanged**; their old CDC stays referenced by old manifests until offline GC.
- **Column names starting with `__` are reserved** (`__seq`, `__op`, `__snapshot`, `__image`).

## Phase 4: Dependency Graph, Relationship Index, Impact Resolver

- `AliasGraph` re-roots each pipeline's alias tree at its anchor. `index_specs(config)` derives the shared index set from all incremental-safe pipelines.
- `ingest` maintains every index in the same snapshot manifest as its table (`tables.<t>.indexes.<name>`): narrow sorted Parquet LSM segments under `index/<table>/<name>/`. A missing or changed index is rebuilt in the next snapshot; unused indexes are dropped.
- `Project.impact(pipeline, a, b)` resolves before images in snapshot a and after images in snapshot b (multi-version catch-up). `scan` reports files, row groups and bytes per purpose.
- `deltaflow inspect --verify-index` compares every index with its table projection.

Trade-offs (also ARCHITECTURE.md §11.4): footer-only pruning on signed ≤64-bit integer keys; values never pass through Python (exact TIMESTAMP_NS/UBIGINT); index names carry a digest; byte accounting is computed from Parquet metadata; a missing index causes a reported table scan; residual filters are ignored (AK is a sound superset). Since Phase 7a every footer and row group is read and counted at most once per run (ScanLedger cache).

## Phase 5: incremental refresh, result diff, commit, sinks

1. The Impact Resolver computes the affected partition keys (exact DuckDB temp table).
2. A downward closure on snapshot `b` builds D'(T) from the Relationship Index.
3. The unchanged business SQL runs over D' in a sandbox connection (`enable_external_access=false`, `lock_configuration=true`); output is restricted to the affected partitions.
4. Result Diff compares new and old rows on `result_key`, null-safe: I / U / D / no change.
5. One consumer commit (`put_if_absent`) publishes result segments, change log and input progress together.
6. Sinks run last (Sink SPI, idempotent, failures retried by the next run).

Fallback reasons: `UNSAFE_SQL:<code>` (or rejection with `--strict` / `fallback: error`), `NO_BASELINE`, `PLAN_CHANGED`, `CONSUMER_BEHIND_RETENTION`, `COST_FALLBACK` (ratio 1 disables it), `SCHEMA_MISMATCH`; `NO_NEW_SNAPSHOT` makes no commit but catches up sinks. External-data SQL is never executed.

Limitations: HUGEINT results stored as DECIMAL(38,0); sinks must not share a directory and conflicting files are errors; full refresh materializes the used tables; results are not compacted or GC'd; schema changes reset the change log.

## Phase 6: test coverage map

The oracle runs the business SQL independently in plain DuckDB on the committed input snapshot and compares ordered schema, rows (bidirectional `EXCEPT ALL`), duplicate keys and a replay of every change log.

| Acceptance item (CLAUDE.md) | Tests |
|---|---|
| Random multi-round increments, reproducible seeds | `test_run.py::test_random_rounds_incremental_equals_full`, `test_e2e.py::test_random_rounds_second_domain` |
| Any related table / several tables / FK changes / multi-level / self-join | random tests, `test_impact.py`, `test_run.py::test_deterministic_changes` |
| Composite / non-root anchor, half-NULL FK, CTE aggregate | `test_e2e.py` |
| Delete to empty and repopulate | `test_e2e.py::test_random_rounds_second_domain` |
| LEFT JOIN match changes, one-to-many aggregates | `test_run.py::test_deterministic_changes`, random tests |
| Pipelines sharing state with different progress | random tests, `test_state_*` |
| Batch failure recovery | `test_e2e.py::test_failure_injection_every_write_point`, `test_run.py::test_failure_before_commit_and_sink_catch_up`, `test_state_recovery.py` |
| Concurrency | `test_e2e.py::test_concurrent_runs_and_ingest`, `test_state_recovery.py` |
| Unsupported SQL falls back or is rejected | `test_e2e.py::test_unsafe_sql_falls_back_to_full_with_identical_results`, `test_run.py::test_unsafe_sql_falls_back_or_rejects`, `test_external_file_sql_never_executed` |
| Type precision | `test_e2e.py::test_precision_composite_exotic_partition`, `test_phase4_regressions.py`, `test_run.py::test_hugeint_sum_and_null_partition_exact` |
| Oracle sensitivity | `test_e2e.py::test_sensitivity_oracle_detects_missing_before_images`, `test_impact.py::test_sensitivity_before_images_required` |
| Small increment avoids full scans (metered) | `test_run.py::test_small_increment_reads_little`, `test_impact.py::test_small_change_reads_few_row_groups` |
| Benchmark harness | `test_benchmark.py` |
| Sink / Runtime SPI, SDK example | `test_spi.py` |
