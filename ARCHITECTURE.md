# DeltaFlow Architecture Design

> 状态：Phase 1 设计稿，Phase 2–7 已按本文实现并在各节“第一版实现取舍”中记录偏差（§6.8 压实未实现、§11.4、§12.5、§16 按实现更新）。性能结论只以 [docs/BENCHMARK_REPORT.md](docs/BENCHMARK_REPORT.md) 的实测为准；本文中的扫描量“设计预期”不是成果——实测中增量刷新在全部 8 个场景都慢于全量刷新。限制汇总见 [docs/KNOWN_LIMITATIONS.md](docs/KNOWN_LIMITATIONS.md)。
> 范围：本地核心引擎、CLI、Python SDK、本地文件与 Parquet。不含任何云、分布式或 Web UI 依赖。

---

## 0. 阅读指引

| 关注点 | 章节 |
|---|---|
| 影响键集合在多表变更、外连接下无遗漏的证明 | §9（定理 2、推论）、§10 |
| 如何判断 SQL 可安全增量 | §8（条件 C1–C13、拒绝原因码）、§9（定理 1） |
| 共享状态与多 Pipeline 独立追赶 | §6.6、§6.7、§14 |
| 可验证的低扫描量 | §11、§15 |
| 失败恢复、并发、提交边界 | §6.4–§6.8、§14 |
| 验证计划 | §18、§19 |

---

## 1. 目标、非目标与关键取舍

### 1.1 目标
- 同一输入状态版本下，Incremental Refresh 结果与 Full Refresh **逐行完全一致**（表结构、键、值、NULL、行数）。
- 大存量小增量时，增量路径的读取量与 |变更| × 关联扇出 成正比，而非与存量成正比；该性质由扫描账本（ScanLedger）实测验证。
- 复用原始业务 SQL 文本：增量执行时运行的是**同一段 SQL**，只改变表名绑定的数据范围并注入一个分区过滤条件。
- 状态完全存放在 StorageProvider 中（本地目录），运行进程无状态，可随时销毁重启。

### 1.2 非目标（第一版）
- 分布式/流式执行、亚秒级延迟、跨进程并行写同一表。
- 任意 SQL 的增量化：超出 §8 子集的 SQL 只做全量，或按配置拒绝。
- 日志级 CDC（保留每个中间版本）：第一版只提供**批次净变化**（§7.6）。
- Schema 演进：第一版表结构固定，变化需重建状态（列入已知限制）。

### 1.3 关键取舍（记录理由）

| 决策 | 选择 | 理由 / 代价 |
|---|---|---|
| 增量算法 | **分区重算（key-partitioned recompute）**，而非代数增量（delta rules / 聚合差分） | 正确性可证明、可复用原 SQL、聚合天然取完整输入；代价是受影响分区要整体重算，扇出大时开销上升 |
| 状态版本模型 | 全局单调 Snapshot ID + 不可变 Parquet 段（LSM：base + delta + tombstone） | 任意历史快照 O(1) 定位；每批只写小文件；读取需合并，靠压实控制段数 |
| 提交原子性 | 不可变 manifest 文件 + `put_if_absent`（本地用 `os.link` 实现） | 本地与对象存储（S3/ADLS 条件写）语义一致；无需外部锁服务 |
| 影响定位 | 旧状态 D0 中反查 before image，新状态 D1 中反查 after image | 对多表同时变化、删除、外键迁移给出统一完备性证明（§9） |
| 索引 | 共享 Relationship Index，作为快照的一部分版本化发布 | 与表数据原子一致；多 Pipeline 共享；代价是额外存储（Benchmark 计入 Storage Overhead） |
| 读取路径 | 增量路径用 pyarrow 按 row group 精确读取再注册进 DuckDB；全量路径直接由 DuckDB 读 Parquet | 增量扫描字节按 Parquet 元数据推导记账（非 OS 实测 IO）；全量路径保持 DuckDB 原生性能 |
| SQL 分析 | `sqlglot`（DuckDB 方言）解析 + 自有子集检查器 | 公开包、可得到带作用域的 AST；无法分析的结构一律拒绝增量 |
| 数值类型 | 增量模式拒绝浮点 SUM 与所有 AVG | 浮点运算顺序敏感，AVG 返回 DOUBLE，无法保证“完全一致”；示例用 DECIMAL |
| 配置模型 | YAML + 独立 `.sql` 文件；dataclass + 显式校验 | 减少依赖；错误信息可控 |
| 默认回退策略 | `fallback: full`，并在输出与提交记录中显式报告原因；`--strict` 改为拒绝 | 既不静默错算，也不让生产任务因保守判定而中断 |

---

## 2. 术语与符号

- **Source Table（源表）**：外部数据（本版为本地 CSV/Parquet 文件），有声明主键 `pk`。
- **State（共享状态）**：DeltaFlow 维护的源表版本化副本、CDC Log、Relationship Index、Watermark。
- **Snapshot `s`**：状态的一个全局一致版本，整数单调递增。`D_s` 表示快照 `s` 下所有表的内容。
- **Pipeline**：一段业务 SQL `Q` + 结果键配置。其结果 `R` 由 Pipeline 自己的提交序列维护。
- **Alias（别名节点）**：SQL 中每个 FROM 项（同一张表的不同别名是不同节点）。
- **Anchor（锚别名）** `A`：选定的重算单位所在别名。
- **Partition Key（分区键）** `π`：Anchor 的若干列；重算的最小单位。业务语义上即“受影响的最终业务主键”。
- **Result Key（结果键）** `κ`：结果行的唯一标识，`π ⊆ κ`（作为输出列）。
- **Δ_T(a,b]**：表 T 从快照 a 到 b 的净变化，每个主键至多一条，含 before image（在 `D_a` 中的行，可空）与 after image（在 `D_b` 中的行，可空）。
- **AK**：影响键集合（affected partition keys）。

---

## 3. 总体架构

### 3.1 模块图

```
                 ┌──────────────── CLI (deltaflow ...) ───────────────┐
                 │                Python SDK (deltaflow.Project)      │
                 └───────────────────────┬────────────────────────────┘
                                         │  Runtime SPI (LocalRuntime)
                 ┌───────────────────────▼────────────────────────────┐
                 │                    Core Engine                     │
  Config(YAML)──►│ config ─► sql.analyzer ─► graph ─► planner         │
  SQL files  ──► │                                │                   │
                 │   cdc.generator ──► state.manager ◄── index        │
                 │        ▲                 │  ▲         ▲            │
                 │        │                 ▼  │         │            │
                 │   connectors.source   impact.resolver ┘            │
                 │                          │                         │
                 │                 engine.incremental / engine.full   │
                 │                          │                         │
                 │                     diff.result ─► pipeline commit │
                 │                          │                         │
                 │                     connectors.sink                │
                 └──────────────┬──────────────────────────┬──────────┘
                                │ StorageProvider SPI      │ ScanLedger / Metrics
                         LocalStorageProvider        (bytes, row groups, RSS, temp disk)
```

### 3.2 包结构（Phase 2 落地）

```
pyproject.toml
src/deltaflow/
  __init__.py            # SDK 入口：Project, RunResult ...
  cli.py                 # argparse，子命令 → SDK
  errors.py              # 错误类型与退出码
  config/                # YAML 模型、加载、校验
  sql/                   # sqlglot 解析、规范化、子集检查、QueryModel
  graph/                 # Dependency Graph（表级 + 别名级）
  storage/               # StorageProvider SPI + local 实现
  state/                 # manifest、段读写、提交协议、保留/GC、pins、consumers
  cdc/                   # CDC Generator、删除对账、冲突处理
  index/                 # Relationship Index 定义、构建、增量维护、查找
  impact/                # Impact Resolver
  engine/                # 计划生成、全量执行、增量执行、回退决策
  diff/                  # Result Diff、变更日志、重放
  connectors/            # Source/Sink SPI + csv/parquet 实现
  runtime/               # Runtime SPI + LocalRuntime
  metrics/               # ScanLedger、峰值内存、临时盘采样
  benchmark/             # 数据生成器、基准矩阵、报告
examples/insurance/      # 示例配置、SQL、数据生成脚本
tests/                   # unit / property / failure-injection / e2e
```

依赖（项目本地 venv 安装）：`duckdb`、`pyarrow`、`sqlglot`、`pyyaml`；开发依赖 `pytest`。版本在 Phase 2 实际安装后锁定并写入 README。

---

## 4. 数据流

### 4.1 Ingest（源 → 共享状态，生成新快照）

```
Source ──extract(window)──► 候选行 ──去重/冲突检查──► 与 D_prev 按 pk 比对 ──► Δ_T（I/U/D + before/after）
   └─extract_full_keys()──► 完整键集 ──对账──► 物理删除 D ┘
Δ_T ──► delta 段(upsert/tombstone) + CDC Log 文件 + 各索引 delta 段
所有表 ──► 写 manifest snap-(prev+1)（put_if_absent，原子发布）
```

### 4.2 Pipeline Run（共享状态 → 结果）

```
读取 Pipeline 最近提交 (consumed=a, fingerprint) ; 选择目标快照 b ; pin(a,b)
  ├─ 前置检查失败 / SQL 不安全 / 代价过高 ──► Full Refresh（报告原因）或拒绝
  └─ 增量：
     1 组合 CDC Log (a,b] → 各表净变化 Δ_T，按 Pipeline 引用列过滤无关更新
     2 Impact Resolver：before image 在 D_a 反查、after image 在 D_b 反查 → AK
     3 下行闭包：在 D_b 中经索引取出 AK 相关的全部输入行（含聚合所需完整子行）
     4 原 SQL + 注入分区过滤，在受限视图上执行 → R_new(AK)
     5 读取上次结果中分区 ∈ AK 的行 → R_old(AK)
     6 Result Diff → I/U/D/NoChange；写结果 delta 段与变更日志
     7 put_if_absent(commit-K)：结果版本与消费进度 b 在同一文件原子发布
     8 提交后：Sink 投递（幂等）、更新 consumer 登记、释放 pin
```

---

## 5. 配置模型

### 5.1 `deltaflow.yaml`（示意）

```yaml
version: 1
project: insurance_demo
state:
  storage: {type: local, path: .deltaflow/state}
  retention: {min_snapshots: 20, protect_consumers: true, max_consumer_lag_snapshots: 1000}   # 仅离线 GC 使用（§6.8）
  compaction: {max_delta_segments: 16, max_delta_ratio: 0.1, target_file_rows: 262144, row_group_rows: 16384}
engine:
  duckdb: {memory_limit: 2GB, threads: 4}
  temp_dir: .deltaflow/tmp
tables:
  policy:
    primary_key: [policy_id]
    schema: {policy_id: BIGINT, customer_id: BIGINT, product_id: BIGINT, parent_policy_id: BIGINT,
             policy_number: VARCHAR, status: VARCHAR, updated_at: TIMESTAMP}
    source: {type: parquet, path: data/source/policy/*.parquet}
    change_tracking: {mode: timestamp, column: updated_at, lookback: 10m, sequence_column: null,
                      safety_lag: 0s, on_conflict: error, stale_rows: ignore}
    delete_detection: {mode: full_key_reconcile, every_n_batches: 1, max_delete_ratio: 0.2}
    cluster_by: [policy_id]
  coverage:
    primary_key: [coverage_id]
    cluster_by: [policy_id, coverage_id]
    # ...
relationships:            # 显式关系：用于一致性检查、索引选择、代价估计；不作为正确性前提
  - {from: policy.customer_id, to: customer.customer_id, cardinality: many_to_one}
  - {from: policy.parent_policy_id, to: policy.policy_id, cardinality: many_to_one}
  - {from: coverage.policy_id, to: policy.policy_id, cardinality: many_to_one}
pipelines:
  policy_summary:
    sql: pipelines/policy_summary.sql
    result_key: [policy_id]
    partition_by: [p.policy_id]       # 可省略，自动推断（§8.4）
    incremental: {fallback: full, max_affected_ratio: 0.2}
    sinks:
      - {type: parquet_changes, path: output/policy_summary/changes}
```

`change_tracking.mode` 取值：`timestamp`（按时间戳增量）、`full_snapshot`（每次全量快照比对，适合小维表如 Product）。`delete_detection.mode`：`none`、`soft_delete {column, deleted_values}`、`full_key_reconcile`。

### 5.2 示例业务 SQL（`policy_summary.sql`）

```sql
WITH cov AS (
  SELECT policy_id, COUNT(*) AS coverage_count, SUM(premium) AS total_premium
  FROM coverage GROUP BY policy_id
),
paid AS (
  SELECT policy_id, SUM(amount) AS paid_amount, MAX(paid_at) AS last_paid_at
  FROM payment WHERE status = 'SETTLED' GROUP BY policy_id
)
SELECT p.policy_id, p.status, c.customer_id, c.full_name, a.city, pr.product_name,
       parent.policy_number AS parent_policy_number,
       COALESCE(cov.coverage_count, 0) AS coverage_count,
       COALESCE(cov.total_premium, 0)  AS total_premium,
       COALESCE(paid.paid_amount, 0)   AS paid_amount, paid.last_paid_at
FROM policy p
JOIN customer c        ON c.customer_id = p.customer_id
LEFT JOIN address a    ON a.address_id = c.address_id
JOIN product pr        ON pr.product_id = p.product_id
LEFT JOIN policy parent ON parent.policy_id = p.parent_policy_id
LEFT JOIN cov          ON cov.policy_id = p.policy_id
LEFT JOIN paid         ON paid.policy_id = p.policy_id
```

别名树（根为 anchor `p`）：

```
p (policy, anchor, π = p.policy_id)
├── c      INNER  c.customer_id = p.customer_id
│   └── a  LEFT   a.address_id = c.address_id
├── pr     INNER  pr.product_id = p.product_id
├── parent LEFT   parent.policy_id = p.parent_policy_id     （自关联：policy 的第二个别名）
├── cov    LEFT   cov.policy_id = p.policy_id               （聚合派生表，基于 coverage）
└── paid   LEFT   paid.policy_id = p.policy_id              （聚合派生表，基于 payment）
```

第二个示例 Pipeline（共享同一状态、不同锚与消费进度）：

```sql
SELECT c.customer_id, c.full_name, COUNT(p.policy_id) AS policy_count, SUM(cv.premium) AS total_premium
FROM customer c
LEFT JOIN policy p    ON p.customer_id = c.customer_id
LEFT JOIN coverage cv ON cv.policy_id = p.policy_id
GROUP BY c.customer_id, c.full_name
```

---

## 6. Shared State Manager

### 6.1 存储布局

```
.deltaflow/state/
  manifests/snap-0000000042.json          # 不可变；put_if_absent 发布
  data/<table>/seg-<snap>-<uuid>.parquet  # 基础表段（base 或 delta）
  cdc/<table>/cdc-<snap>-<uuid>.parquet   # 该快照的 CDC Log
  index/<table>/<index>/seg-<snap>-<uuid>.parquet
  pins/<run_id>.json                      # 运行中读取的快照租约
  consumers/<pipeline>.json               # 消费进度缓存（权威来源是 pipeline 提交）
.deltaflow/pipelines/<name>/
  commits/commit-0000000007.json          # 不可变；结果版本 + 消费进度的唯一提交点
  result/seg-<commit>-<uuid>.parquet      # 结果表段（LSM，按 π 聚簇）
  changes/changes-<commit>-<uuid>.parquet # 结果变更日志
  sinks/<sink>.progress.json
.deltaflow/tmp/<run_id>/                  # DuckDB spill 与临时文件，运行结束删除
```

所有数据文件名含 UUID，**只新建不覆盖**。唯一需要互斥语义的是 manifest 和 commit 文件，通过 `put_if_absent` 实现。

### 6.2 段模型（LSM）

每张表（以及每个索引、每个 Pipeline 结果表）是一组段：

- 段文件列：业务列 + `__seq BIGINT`（写入该段的快照/提交号）+ `__op CHAR`（`U`=upsert，`D`=tombstone）。
- **base 段**：压实后的完整内容，按 `cluster_by` 排序，按 key range 切分为多个文件（`target_file_rows`），文件之间 key range 不重叠。
- **delta 段**：一次 ingest 中该表的净变化（每个 pk 至多一行）。
- 读取语义：`version(D_s, T) = { 每个 pk 取 __seq 最大的行，丢弃 __op='D' }`，仅考虑快照 s 的 manifest 列出的段。
- 每个段在 manifest 中记录：行数、字节数、`__seq`、各列（pk、cluster_by、被索引列）的 min/max；Parquet 自身还保存 row group 级统计。

每批写入只产生小 delta 段，**不重写整个数据集**。压实（§6.8）把 delta 合并入与之 key range 重叠的 base 文件，只重写被触及的 base 文件。

### 6.3 Snapshot Manifest

```json
{
  "format_version": 1,
  "snapshot_id": 42, "parent_id": 41, "kind": "ingest | reconcile | compaction | index_build",
  "created_at": "2026-12-25T10:00:00Z",
  "tables": {
    "policy": {
      "schema": {"policy_id": "BIGINT", "...": "..."}, "schema_hash": "…",
      "segments": [{"path": "data/policy/seg-40-….parquet", "seq": 40, "kind": "base", "rows": 1000000,
                    "bytes": 12345678, "stats": {"policy_id": [1, 250000], "customer_id": [3, 99990]}}],
      "cdc": {"path": "cdc/policy/cdc-42-….parquet", "inserts": 3, "updates": 10, "deletes": 1} ,
      "indexes": {"policy__customer_id": {"columns": ["customer_id"], "carry": ["policy_id"],
                  "segments": [ ... ]}},
      "watermark": {"high": "2026-12-25T09:59:00", "lookback": "PT10M", "last_reconcile_snapshot": 42},
      "row_count": 1000002
    }
  },
  "checksum": "sha256:…"
}
```

- manifest 列出**完整**段列表，读取任意快照只需一次 manifest 读取。
- `cdc` 只记录本快照产生的 CDC 文件；区间 (a,b] 的 CDC 通过依次读取 manifest a+1..b 获得。
- 当前快照 = `manifests/` 下编号最大且校验和有效的文件（可选 `_LATEST` 提示文件，非权威）。

### 6.4 提交协议（ingest 与 pipeline 共用）

1. 以 UUID 文件名写入每个数据文件（Parquet）→ fsync 文件 → fsync 其所在目录（新建目录时还要 fsync 父目录）。全部数据文件完成后才进入下一步。
2. 检查 `_MAINTENANCE.lock` 不存在（§6.8）。
3. 生成 manifest/commit JSON（含 checksum 与本次 `writer_run_id`），写入同目录临时文件 → fsync 文件。
4. `os.link(tmp, final)`（目标已存在时原子失败）→ fsync manifests/commits 目录 → 删除 tmp 并 fsync 目录（失败不影响提交）。
5. link 成功即视为已提交；`FileExistsError` 即并发冲突。

**提交后错误与重试**：若 link 之后的步骤（目录 fsync、tmp 清理、后续日志）抛错，或进程在 link 前后崩溃导致结果未知，调用方不得盲目重试发布。重试时先读取 `final`：存在且 `writer_run_id`、checksum 与本次一致 → 视为已提交成功；存在但不一致 → 并发冲突；不存在 → 本次未提交，可从头重试（数据文件用新的 UUID 重新写出，旧文件留作孤儿）。目录 fsync 失败报告为 `DURABILITY_UNCERTAIN` 错误（退出码 5），但不回滚已可见的提交。

性质：
- **原子性**：读者只通过 manifest/commit 找到数据；第 3 步之前的任何崩溃只留下未被引用的孤儿文件，由 GC 清理。
- **无撕裂读**：manifest 在 link 前已完整写入并 fsync；读者还校验 checksum。
- **单调性**：快照号/提交号连续，`parent_id` 必须等于发布时看到的最新号。

### 6.5 并发模型

- 读者从不加锁：读取固定快照的不可变文件。
- 写者乐观并发：两个 ingest 同时发布 `snap-N` 只有一个成功；失败方放弃本次结果，按最新快照重新抽取与比对（`max_retries` 可配）。由于 CDC 由“抽取结果 vs 当前状态”比对得出，重试不会产生重复变更。
- 同一 Pipeline 两个并发 run 争用 `commit-K`：失败方若发现已存在的 `commit-K` 的 `input_snapshot` 与 `plan_fingerprint` 与自己相同，视为幂等成功；否则报告 `COMMIT_CONFLICT`（退出码 3），不做任何发布。
- Ingest 与 Pipeline 互不阻塞：Pipeline 在开始时固定 a、b，新快照不影响本次运行。

### 6.6 共享状态与独立消费

- 多个 Pipeline 读取同一状态命名空间；状态本身不记录任何 Pipeline 的结果。
- 每个 Pipeline 的消费进度 = 最近一次 commit 的 `input_snapshot`，只存在于该 Pipeline 自己的 commit 文件中。
- Relationship Index 是共享状态的一部分：索引集合 = 所有已注册 Pipeline 需求的并集 + 配置显式声明（§11.3）。
- `consumers/<pipeline>.json` 只是给保留策略用的进度缓存；它落后于真实进度只会让保留更保守，不影响正确性。

### 6.7 多版本追赶

Pipeline 从 a 追到 b（b − a 可能很大）时：

- 正确性只依赖 `D_a`、`D_b` 两个一致状态和 (a,b] 的净变化（§9 定理 2 对任意 D0→D1 成立），中间快照内容无关。
- 净变化组合：对每个 pk，before image 取区间内**第一条** CDC 记录的 before，after image 取**最后一条**的 after；若两者在全部列上 null-safe 相等则丢弃（改了又改回）。测试将该组合结果与“直接按 pk 读 D_a、D_b”对拍。
- 默认一步追到最新；`--max-snapshots-per-step N` 可分段追赶以限制单次 Δ 规模，每段都是独立正确的提交，最终结果相同，只是变更日志粒度更细。
- 若 a 已被保留策略清除或 (a,b] 的 CDC 文件缺失，增量不可行 → Full Refresh，报告 `CONSUMER_BEHIND_RETENTION`。

### 6.8 保留、压实、GC

**第一版决定：在线 GC 禁用；过期与删除只允许离线独占执行。** 理由：pin 写入与 GC 扫描之间存在竞态（GC 读取 pin 列表后，新 run 才写 pin 并开始读取即将删除的快照）；`gc_grace_seconds` 也不能保护慢写者（写者在 grace 之前写出的数据文件，可能在 grace 过期后才 link manifest，GC 已将其视为孤儿删除）。这两点没有外部锁服务无法在线消除。

- **离线独占 GC**：`deltaflow maintain --expire --gc --offline`。前提是运维方保证已停止所有 DeltaFlow 进程。工具先以 `put_if_absent` 创建 `state/_MAINTENANCE.lock`；所有 ingest/run 在开始时以及发布 manifest/commit **之前**检查该锁，存在即中止（退出码 3），不发布。工具在持锁状态下再次确认没有未过期 pin，然后执行过期与删除，最后删除锁。这仍依赖“运维已停机”的前提：已在发布前检查点之后的写者无法被检测，文档明确为操作约束。
- **Pin**：第一版只作为保留策略的输入和诊断信息（`inspect` 显示），**不**作为在线并发保护机制。
- **保留**：离线 GC 时，保留快照 s 当且仅当满足任一：s 是最新；s 在最近 `min_snapshots` 内；`protect_consumers` 且 s ≥ 某个已注册 consumer 的进度（lag 超过 `max_consumer_lag_snapshots` 的 consumer 不再受保护，下次将全量）。
- **过期**：删除不保留的 manifest（从小到大），再删除不被任何剩余 manifest/commit 引用的数据文件（含孤儿文件）。离线时不存在进行中的写者，不需要 grace。
- 未执行 GC 时存储只增不减，Storage Overhead 在 Benchmark 中如实计量。
- **压实**：delta 段数或比例超阈值时，合并 delta 到 key range 重叠的 base 文件，发布 `kind=compaction` 快照（逻辑内容不变，CDC 为空）。旧快照仍引用旧文件，直到过期。
- Pipeline 结果表同样适用：保留最近 N 个 commit，旧 commit 的变更日志可在所有 sink 投递之后清理。

---

## 7. CDC Generator

### 7.1 输入类型：完整键集与局部增量严格区分

| 类型 | 含义 | 能推出删除吗 |
|---|---|---|
| `PartialDelta(window=[L,U])` | 时间戳窗口内被修改过的行 | **否**。缺席不代表删除 |
| `FullSnapshot(as_of)` | 源表此刻的全部行 | 是 |
| `FullKeySet(as_of)` | 源表此刻全部主键（声明 `complete=True`） | 是 |

三者是不同的 Python 类型，删除推导函数只接受 `FullSnapshot` 或 `FullKeySet`，类型层面杜绝用局部增量推导删除。

### 7.2 版本序与状态合并规则

每个源行的版本 `ver = (ts, seq)`（`seq` 为可选 sequence 列，缺省为 NULL 且排序最低）。状态中每个 pk 保存当前行及 `__src_ver`。合并规则：

- 候选行 `ver > 状态 ver` → 采纳（I 或 U，若全部列 null-safe 相等则无变化）。
- 候选行 `ver == 状态 ver` 且内容相同 → 无变化（重复读取，幂等）。
- 候选行 `ver == 状态 ver` 但内容不同 → **冲突**，按 `on_conflict`：`error`（默认，整批失败不提交）。
- 候选行 `ver < 状态 ver` → **陈旧行**，按 `stale_rows`：`ignore`（默认，计数并报告）/ `error`。

冲突规则是确定的：`ver` 相同而内容不同**始终**报错（`on_conflict` 第一版只有 `error`），不按文件顺序、到达顺序或其他隐式规则挑选；需要区分同时间戳版本的源必须提供 `sequence_column`。该规则使状态对“同一批增量输入以任意顺序、任意次数到达”保持确定（交换律、幂等），是重试与重放的基础。

**完整快照权威**：`full_snapshot` 模式（或定期的 full_snapshot 对账）中，源的完整行集是该时刻的权威状态：对账后状态被**直接设为**快照内容（快照中存在而状态中不同 → U/I，即使其 `ver` 低于状态 ver 也以快照为准；快照中不存在 → D）。§7.2 的陈旧行规则只适用于增量输入。

### 7.3 时间戳边界

- 上一快照的水位 `W`。本次窗口：`L = W − lookback`（**含**），`U = max(W, 可见最大 ts − safety_lag)`（**含**）。只抽取 `L ≤ ts ≤ U` 的行；新水位 `W' = U`，在新 manifest 中与数据一同原子发布。**水位单调不减**：源可见最大 ts 变小（行被删除、源被清空、文件被替换）时水位保持 W，不回退。
- **空源**：源无行或窗口内无行是合法输入，增量结果为空，水位不变；空源本身不推出任何删除（删除只由 §7.5 推出）。
- **同时间戳**：下界闭区间 + 回看窗口保证上一轮 `ts == W` 但晚于上次抽取才可见的行会被再次覆盖；重复读到的未变行被 §7.2 规则消解为无变化。
- **迟到**：`ts < L` 时才可见的行不会被增量抽取捕获。**完整键集不能修复迟到更新**（它只有主键，看不到内容变化）；迟到的内容更新只能由 `full_snapshot` 对账修复。键集中存在而状态中不存在的主键（迟到插入）报告为 `MISSING_KEYS` 警告，同样需要 full_snapshot 对账或扩大 lookback 才能取回内容。在修复之前状态可能落后于源，这是**明确的语义边界**，`inspect` 报告每张表上次 full_snapshot 对账快照与 MISSING_KEYS 计数。
- 文件型源默认 `safety_lag: 0`（文件为静态快照）；“活”数据源应设置大于最大事务提交延迟的 `safety_lag`。
- `ts` 为 NULL 的行：`error`（默认）或配置 `null_ts: treat_as_max` 视为每次都在窗口内（每次都比对）。
- 主键为 NULL 或主键不完整：行级错误，整批失败。

### 7.4 批内重复

同一批候选中同一 pk 多行：取 `ver` 最大者；完全相同的行合并；`ver` 并列且内容不同 → 冲突（§7.2）。

### 7.5 物理删除对账

- `full_key_reconcile`：每 `every_n_batches` 批，获取 `FullKeySet(as_of=T_k)`。
  - **时序约束（防复活）**：键集必须在本批增量抽取**之后**获取，且 `T_k ≥ U`（键集不早于增量窗口上界）。键集早于增量数据、或来自其他批次的键集，一律拒绝用于本批（`STALE_KEY_SET`，整批失败）。
  - `删除集 = (先应用本批增量后的存活 pk) − FullKeySet`。本批增量中出现的 pk **不**被豁免：增量是 ≤ U 的旧观测，键集是 ≥ U 的新观测，二者冲突时以较新的键集为准，否则已删除的行会被旧增量“复活”。
  - 保护：删除比例 > `max_delete_ratio` 或键集为空时默认判定为输入可疑（截断文件、空导出），整批失败，不提交。**合法全删/大比例删除**须显式确认：配置 `allow_mass_delete: true` 或命令行 `--confirm-mass-delete <table>`（只对本次生效），确认后正常输出全部 D。
- `soft_delete`：标记列命中时输出 D（after image 为空）。
- **墓碑与重新插入**：删除写 tombstone，并在 `__src_ver` 记录被删行的版本 `ver_del`。规则：
  1. 增量抽取再次看到该 pk 且 `ver > ver_del` → 重新插入（I）。
  2. `ver ≤ ver_del` → 按陈旧行处理（不复活）。
  3. full_snapshot 对账中出现 → 以快照为准插入（完整快照权威）。
  4. 只在完整键集中出现而无行内容 → 不插入，报告 `MISSING_KEYS`（键集不能提供行内容）。
- `full_snapshot` 模式：直接对完整行集做 full outer join 比对，得到 I/U/D，无需单独键集。

### 7.6 批次净变化 vs 日志级 CDC

DeltaFlow 输出的 CDC Log 是**每快照、每主键至多一条的净变化**：

| 源内在一批窗口内的真实历史 | 日志级 CDC | DeltaFlow 批次净变化 |
|---|---|---|
| insert → update → update | I, U, U | I（after = 最终行） |
| update A→B→A | U, U | 无变化 |
| insert → delete | I, D | 无（或从未可见） |
| delete → re-insert | D, I | U（若内容不同）/ 无 |

基于时间戳抽取本来就看不到中间版本；增量计算只依赖快照边界上的状态，因此净变化对结果正确性是充分的。若未来接入日志型源，入口处先按 pk 折叠为净变化。CDC Log 行格式：`__snapshot, __op (I/U/D), __image (B/A), pk..., 业务列..., __src_ver`。

---

## 8. SQL 子集与 Dependency Graph

### 8.1 处理流程

1. `sqlglot.parse_one(sql, read="duckdb")`；必须恰好一条 `SELECT`。
2. 依据配置 schema 做列限定（qualify），所有列引用解析到具体别名；未知表/列 → 校验错误。
3. 内联非递归 CTE（每次引用视为独立别名节点）。
4. 构建别名级关联图，识别每个节点：基础表别名 / 过滤派生表 / 聚合派生表。
5. 运行子集检查（§8.2），确定 anchor 与 π（§8.4），产出 `QueryModel` 与安全结论（`incremental_safe: bool, reasons: [code...]`）。
6. 计算 `plan_fingerprint = sha256(规范化 SQL + 相关配置 + 相关表 schema_hash + 引擎格式版本)`。

### 8.2 第一版可增量的 SQL 子集（条件 C1–C13）

| # | 条件 | 违反时原因码 |
|---|---|---|
| C1 | 单条 SELECT；允许非递归 CTE；禁止 UNION/INTERSECT/EXCEPT、LIMIT/OFFSET、QUALIFY、窗口函数、SAMPLE | `SET_OPERATION`, `LIMIT`, `WINDOW_FUNCTION`, ... |
| C2 | FROM 项只能是配置中声明的表，或 C9 允许的派生表；禁止表函数（`read_parquet` 等）、LATERAL、VALUES | `EXTERNAL_TABLE_FUNCTION`, `UNSUPPORTED_FROM_ITEM` |
| C3 | 只允许 `JOIN`（INNER）和 `LEFT JOIN`；禁止 RIGHT/FULL/CROSS/逗号连接/NATURAL/USING 以外的隐式连接 | `UNSUPPORTED_JOIN_TYPE` |
| C4 | 每个 ON 条件只引用“新加入别名”与“恰好一个已有别名”，且至少含一个列=列等值合取项；其余合取项为只引用这两个别名的确定性谓词 | `NON_EQUI_JOIN`, `JOIN_REFERENCES_MULTIPLE_ALIASES` |
| C5 | 别名图是树（由 C4 保证无环） | `CYCLIC_JOIN_GRAPH` |
| C6 | **Inner core 规则**：INNER JOIN 的已有别名不能位于任何 LEFT JOIN 的可空侧（即 INNER 边只能连接在从首表出发仅经 INNER 边可达的别名上）| `INNER_JOIN_ON_NULLABLE_SIDE` |
| C7 | Anchor 属于 inner core；π 是 anchor 的普通列，全部以直接列引用出现在输出中，且**强制校验 π ⊆ result_key**（按输出列名映射）；有聚合时必须有显式 GROUP BY，π ⊆ GROUP BY，GROUP BY 只含普通列；禁止 GROUPING SETS / ROLLUP / CUBE；禁止无 GROUP BY 的聚合（隐式全局聚合，含仅在 HAVING 中出现的聚合）；π 列类型不得为 FLOAT/DOUBLE | `ANCHOR_ON_NULLABLE_SIDE`, `PARTITION_KEY_NOT_IN_OUTPUT`, `PARTITION_KEY_NOT_IN_RESULT_KEY`, `GROUPING_SETS`, `GLOBAL_AGGREGATE`, `FLOAT_PARTITION_KEY` |
| C8 | WHERE/HAVING/SELECT 中无子查询（标量、IN、EXISTS） | `SUBQUERY` |
| C9 | 派生表/CTE 只允许两种形式：(a) 单表 + WHERE 的过滤投影，其参与外层连接的列必须是基础列的**原样直接引用**（不得是表达式、CAST、COALESCE 等改值操作；仅允许不改值的重命名），否则 S 的等值定义与基础行不对应；(b) 单表 `SELECT g_cols, aggs FROM t [WHERE ...] GROUP BY g_cols [HAVING ...]`，其连接列 ⊆ g_cols，且该派生节点是树的叶子、不能做 anchor | `UNSUPPORTED_DERIVED_TABLE` |
| C10 | 所有函数在确定性白名单内（算术、比较、CASE、COALESCE、CAST、字符串、日期运算等）；禁止 `now()`、`current_*`、`random()`、`uuid()` 等；顺序敏感聚合（`string_agg`、`list`、`first`、`any_value`）必须带聚合内 ORDER BY 且排序键覆盖全部输入列（否则拒绝） | `NONDETERMINISTIC_FUNCTION`, `UNKNOWN_FUNCTION`, `ORDER_SENSITIVE_AGGREGATE` |
| C11 | 聚合白名单仅为 `COUNT(*)`、`COUNT(x)`、`COUNT(DISTINCT x)`、`MIN`、`MAX`、`SUM(整数/DECIMAL)`、`BOOL_AND/BOOL_OR`；**禁止 AVG**（DuckDB 对整数/DECIMAL 的 AVG 返回 DOUBLE，结果经浮点运算，不纳入可证明一致范围；用户可改写为 `SUM(x)` 与 `COUNT(x)` 或显式 DECIMAL 除法）；禁止浮点 SUM 及其他任何非白名单聚合 | `NONDETERMINISTIC_AGGREGATE`, `FLOAT_AGGREGATE_ORDER_SENSITIVE` |
| C12 | **语法白名单**：AST 中每个节点类型都必须在已证明安全的清单内（SELECT/列/字面量/白名单函数与聚合/CASE/CAST/比较与布尔运算/INNER 与 LEFT JOIN/WHERE/GROUP BY/HAVING/DISTINCT/顶层 ORDER BY/非递归 CTE）；出现清单外节点（含 sqlglot 无法完整解析的片段、`*` 展开歧义、PIVOT、ASOF、LATERAL、宏等）一律不可增量 | `UNPROVEN_SYNTAX` |
| C13 | **连接类型精确一致**：每个等值连接对 `P.u = C.v` 两侧规范 DuckDB 类型完全相同（含 DECIMAL 精度/标度、TIMESTAMP 精度与时区），且不是 FLOAT/DOUBLE；禁止依赖隐式类型转换 | `JOIN_TYPE_MISMATCH`, `FLOAT_JOIN_KEY` |

ORDER BY 在顶层允许但被忽略（结果是集合语义）。DISTINCT 允许（π 在输出中，去重不会跨分区合并）。

**精确等价条件（实现必须满足，否则不可增量）**：
- 连接传播、索引查找、下行闭包使用与业务 SQL 完全相同的比较：同一 DuckDB 版本、同一规范类型（C13 保证无隐式转换）、SQL `=` 语义（NULL 不匹配）、默认二进制排序规则（不支持 COLLATE）。索引中的 indexed_cols 以规范类型原值存储，不做任何归一化（大小写、裁剪、哈希）。
- 分区比较（AK 过滤、R_old 选取、π ∈ AK 断言）统一使用 `IS NOT DISTINCT FROM`，π 列类型与 anchor 列规范类型完全相同，非浮点（C7），故 null-safe 相等即值相等。

超出子集的 SQL：`run --mode full` 仍可执行任意引用已声明表的 DuckDB SELECT（C2 的外部函数除外）；`--mode incremental` 根据 `fallback` 配置回退全量或拒绝，原因码写入输出与 commit 记录。

### 8.3 规范化：为什么 C4–C7 足以把查询变成“以 anchor 为根的树”

对树形别名图，按 SQL 左深顺序构造时每条 LEFT 边的可空侧都是新加入的别名。用到的代数恒等式：

- 内连接交换/结合：`(X ⋈ Y) ⋈ Z = X ⋈ (Y ⋈ Z)`（谓词只引用相应两侧时）。
- 左连接结合：`(X ⟕_{xy} Y) ⟕_{yz} Z = X ⟕_{xy} (Y ⟕_{yz} Z)`，当 `p_yz` 对 Y 为 null-rejecting 时成立；C4 要求至少一个列等值项，等值谓词对 NULL 不成立，故满足。
- C6 排除了 `(X ⟕ Y) ⋈_{yz} Z`（不等于 `X ⟕ (Y ⋈ Z)`）这一唯一会破坏树语义的形态。

因此 inner core 内可任意重定根，LEFT 子树挂在其父节点之下；以 inner core 内任一别名为根，查询都等价于“根 ⟶ 子树”的递归树表达式，每条边方向为父 → 子，LEFT 边的可空侧总是子。C7 要求 anchor 在 inner core，于是 anchor 永不位于可空侧，`σ_{A.π=k}` 可下推到 anchor 上：`σ_p(X ⟕ Y) = σ_p(X) ⟕ Y`（p 只引用 X），`σ_p(X ⋈ Y) = σ_p(X) ⋈ Y`。

### 8.4 Anchor 与 π 的推断

1. 配置 `partition_by` 显式给出时直接校验 C7。
2. 否则：有 GROUP BY → 在 GROUP BY 普通列中寻找来自单一 inner-core 别名的列集合，优先首表；无 GROUP BY → 在 `result_key` 映射到的列中选首表（或 inner core 中第一个）的列。
3. 找不到 → `GLOBAL_AGGREGATE` / `NO_VALID_ANCHOR`，不可增量。

### 8.5 Dependency Graph 与配置一致性检查

- **表级图**：节点 = 源表；边 = 配置 relationships ∪ SQL 中的等值连接。用于 `plan` 展示、索引选择、Pipeline 与表的订阅关系（只有被引用的表的变化才触发该 Pipeline）。
- **别名级图**：每个 Pipeline 一棵树（§8.3），节点含 `table, alias, kind(base|filtered|aggregated), parent, edge_type(INNER|LEFT), parent_cols, child_cols, residual_predicates, referenced_columns`。
- 一致性检查（`validate`）：
  - SQL 中引用的表、列存在且类型可比较（连接两侧类型族一致，否则警告：DuckDB 隐式转换语义需与传播一致，见 §10.3）。
  - 每个等值连接要么匹配一条声明的 relationship（任一方向），要么一侧是主键；否则 `UNDECLARED_RELATIONSHIP`（警告，`strict` 下为错误）。
  - `result_key` 列存在于输出；π 映射正确；`cluster_by` 列存在。
  - `validate --data`：在当前快照上检查主键唯一、外键孤儿数、声明为 many_to_one 的父端唯一性，仅报告。
- **重要**：增量正确性**不依赖**外键完整性或声明的基数（§9 的证明只使用连接谓词本身）。孤儿行、违反基数的数据只影响代价估计，不影响结果正确。

---

## 9. 正确性理论

本节给出增量结果等于全量结果的证明。记号：查询 `Q` 满足 C1–C13，anchor `A`，分区键 π；数据库状态 `D`（每张表是按主键唯一的行集合）；`Q(D)|_k` 表示输出中 π = k 的行（**null-safe** 比较，π 含 NULL 时 NULL 视为一个值）。

### 9.1 谱系集合（lineage sets）

对别名树中的每个节点 X，定义在状态 D 下属于分区 k 的谱系集合 `S_X(k, D)`：

- `S_A(k, D) = { r ∈ A(D) : r.π ≡ k }`（`≡` 为 null-safe 相等）
- 对边 `P → C`（等值列 `P.u = C.v`）：`S_C(k, D) = { c ∈ C(D) : ∃ p ∈ S_P(k, D), p.u = c.v }`（SQL `=` 语义，NULL 不匹配）

注意定义**只使用等值合取项**，忽略残余 ON 谓词、WHERE、HAVING 以及派生表内的 WHERE——因此 `S_X` 是“真正参与计算的行”的**超集**，这是故意的：超集不破坏下面的引理，且使传播只需等值索引。

对聚合派生节点 G（基础表 T、分组列 g，连接列 v ⊆ g）：把 G 的“行”视为 T 中的基础行，`S_G(k, D) = { t ∈ T(D) : ∃ p ∈ S_P(k, D), p.u = t.v }`。因为 v ⊆ g，一个分组的所有基础行在 v 上取值相同，所以 `S_G` 总是由**完整分组**构成。

### 9.2 引理 1（夹逼 / 局部性）

对任意状态 D 与任意 D'（逐表 D'(T) ⊆ D(T)），若对每个别名 X（表 T）有 `S_X(k, D) ⊆ D'(T)`，则
`Q(D)|_k = Q(D')|_k = Q_k(D')`，
其中 `Q_k` 是在 Q 中**仅对 anchor 别名 A** 追加谓词 `A.π ≡ k` 的查询。该谓词绑定到别名 A，**不**作用于 A 的基础表 T；同表其他别名（如自关联的 `parent`）读取的仍是完整的 D'(T)。不得用“过滤整个基础表 T”实现 σ。

证明要点（对树结构归纳）：
1. 由 §8.3，`Q` 等价于以 A 为根的树表达式，外层再接 WHERE、GROUP BY/HAVING、投影、DISTINCT；这些外层算子逐行或逐组计算。
2. 树表达式的每个输出元组恰好来自一个 anchor 行 a，以及每个子节点上要么一个与父元组等值匹配的行、要么（LEFT 边）NULL 填充。归纳可知：若 a.π ≡ k，则元组中出现的每个 X 行都在 `S_X(k, D)` 中（它与父行等值匹配，父行在 `S_P` 中）。
3. 对给定 anchor 行 a，每个父元组在子节点上的**匹配集合**只由与之等值匹配的行组成，它们全部在 `S_C(k, D) ⊆ D'(T)` 中；残余谓词只看这两行本身。故匹配集合在 D 与 D' 中相同，INNER 是否丢弃、LEFT 是否 NULL 填充的决定相同。
4. 聚合派生节点：所需分组都是完整分组且全部在 D' 中，故派生行相同；D' 中多出的、来自其他别名需要的 T 行，要么构成与任何 `S_P` 行都不匹配的分组（不会被连接），要么其连接值与某 `S_P` 行匹配——那它属于 `S_G`，所在分组完整。因此不会出现“残缺分组”参与连接。
5. WHERE 逐行、GROUP BY 的分组键包含 π（C7），每个分组内的行全部来自 π = k 的 anchor 行，聚合输入完全相同；C10/C11 保证计算确定。
6. 别名级谓词 `A.π≡k` 可下推到别名 A 的扫描（§8.3，A 不在可空侧），且不改变其他别名的输入，故第三个等式成立。∎

### 9.3 定理 1（分区重算的正确性）

设 `R_prev = Q(D_a)`（归纳假设：上一提交的结果正确），AK 为任意满足“`Q(D_a)|_k ≠ Q(D_b)|_k ⇒ k ∈ AK`”的集合。令
`R_new = (R_prev 去掉 π ∈ AK 的行) ∪ Q(D'_b)|_{AK}`，其中 D'_b 是 §12 下行闭包构造的受限状态，满足引理 1 前提。
则 `R_new = Q(D_b)`（作为多重集合）。

证明：Q(D) 是各分区的不交并（每行属于唯一的 π 值）。对 k ∉ AK，由 AK 的性质 `Q(D_a)|_k = Q(D_b)|_k`，保留旧行正确；对 k ∈ AK，由引理 1 `Q(D'_b)|_k = Q(D_b)|_k`。∎

所以正确性归结为两件事：**AK 无遗漏**（定理 2）与 **下行闭包满足引理 1 前提**（§12.2）。

### 9.4 定理 2（影响键集合完备性）

记 Δ_T 为表 T 在 (a,b] 的净变化，`B_T` 为其 before images（∈ D_a），`F_T` 为其 after images（∈ D_b）。
对别名 X（表 T）及其从根出发的路径 `A = X_0 → X_1 → … → X_m = X`，定义**向上传播**：

- `Up_D(X_j, rows)`：取 rows 在边 `X_{j-1} → X_j` 上的子侧连接列值 V，在状态 D 中找出 `X_{j-1}` 内 `u ∈ V` 的行，递归向上直到 anchor，返回这些 anchor 行的 π 值。对 anchor 自身，`Up_D(A, rows) = { r.π }`。

令
`AK = ⋃_T ⋃_{X 是 T 的别名} ( Up_{D_a}(X, B_T) ∪ Up_{D_b}(X, F_T) )`。

**定理 2**：若 `Q(D_a)|_k ≠ Q(D_b)|_k`，则 k ∈ AK。

证明：
1. 由引理 1，`Q(D)|_k` 完全由族 `{S_X(k, D)}_X` 决定（取 D' = 各 `S_X` 的并即可）。所以存在别名 X 使 `S_X(k, D_a) ≠ S_X(k, D_b)`。
2. 沿路径 `X_0 … X_m = X` 取**最小**的 j 使 `S_{X_j}(k, D_a) ≠ S_{X_j}(k, D_b)`。
3. **j = 0**：存在 anchor 行 r 只在一侧（作为完整行）属于 π ≡ k 的集合。r 不可能是未变化行（未变化行在两侧同时属于或不属于），所以 r ∈ B_A（若在 D_a 侧）或 r ∈ F_A（若在 D_b 侧），其 π ≡ k，被 `Up(A, ·)` 收入 AK。
4. **j > 0**：由最小性，`S_{X_{j-1}}(k, D_a) = S_{X_{j-1}}(k, D_b) =: P`。取对称差中的行 c。
   - 若 `c ∈ S_{X_j}(k, D_a) \ S_{X_j}(k, D_b)`：c ∈ D_a 且与某 p ∈ P 等值匹配。若 c 也在 D_b 中（未变化），则它在 D_b 中同样匹配 p ∈ P，从而 c ∈ `S_{X_j}(k, D_b)`，矛盾。故 c ∉ D_b，即 c 是被删除或被更新行的 before image，c ∈ B_T。由于 p ∈ `S_{X_{j-1}}(k, D_a)`，从 p 沿路径向上在 **D_a** 中必能到达 π ≡ k 的 anchor 行（这正是 S 的定义链），因此 `Up_{D_a}(X_j, {c}) ∋ k`。
   - 对称地，若 `c ∈ S_{X_j}(k, D_b) \ S_{X_j}(k, D_a)`：c ∈ F_T，且 `Up_{D_b}(X_j, {c}) ∋ k`。
5. 注意第 4 步中 X_j 未必就是第 1 步的 X，但 X_j 也是 T' 的一个别名，算法对**每个**别名都做了传播，故 k ∈ AK。∎

**派生聚合节点**：c 换成基础行 t ∈ T，论证完全相同（S_G 按基础行定义）。

### 9.5 推论：各类场景为何不漏

| 场景 | 由定理 2 的哪一步覆盖 | 实际传播路径（以 policy_summary / customer_portfolio 为例） |
|---|---|---|
| 任意关联表变更 | 每张表的每个别名都参与传播 | address 更新 → `customer.address_id` 索引（D_a/D_b）→ `policy.customer_id` 索引 → π |
| 物理删除 | 删除行只有 before image，在 **D_a** 中反查，其祖先在 D_a 中仍存在 | 删除 coverage → before.policy_id 在 D_a → p |
| 外键迁移 | before image 在 D_a 定位旧父链，after image 在 D_b 定位新父链 | coverage.policy_id P1→P2：P1（经 D_a）与 P2（经 D_b）都受影响；customer_portfolio 中分别回到 P1、P2 的客户 |
| 关系链变化（中间层父键改变） | 中间层自身的 before/after 各自在对应状态中向上传播 | policy.customer_id A→C：customer_portfolio 中 A、C 都受影响；其下 coverage 未变也无需单独处理 |
| 多表同时变化 | 定理 2 对任意 D_a→D_b 成立，不假设单表变化；最小 j 论证自动选取“最上层的变化” | 同批删除 policy P2、把 coverage 从 P1 移到 P2、P1 换客户：AK = {A（P1 旧客户，经 D_a）, C（P1 新客户）, B（P2 旧客户，经 D_a）}；coverage 的 after image 在 D_b 中找不到 P2，不产生键，也不需要 |
| LEFT JOIN 无匹配 → 有匹配 | 新插入/更新的子行 after image 在 D_b 中找到父行 | 给无 coverage 的 policy 插入 coverage → p 受影响，coverage_count 0→1 |
| LEFT JOIN 有匹配 → 无匹配 | 子行 before image 在 D_a 中找到父行 | 删除最后一条 coverage → p 受影响 |
| 自关联 / 同表不同别名 | policy 的变化对别名 `p` 与 `parent` 分别传播 | policy X 改 policy_number：作为 `parent` 别名，经 `policy.parent_policy_id` 索引找到所有子保单 |
| 一对多聚合 | 子行变化只定位分区；聚合输入由下行闭包取**完整**子集（§12） | 一条 payment 金额变化 → p；重算时取该 policy 的全部 SETTLED payment |
| 分区键本身变化 | j = 0：anchor before/after 分别给出旧、新 π | customer_portfolio 中无此情形；按 `status` 分组时旧 status 组与新组都重算 |
| 多版本追赶 | 定理只涉及 D_a、D_b | 中间快照不读取 |

**为何 before image 必须在 D_a 中反查**：证明第 4 步只保证 p ∈ `S_{X_{j-1}}(k, D_a)`，即旧状态中存在通往 k 的链；在 D_b 中该链可能已断（祖先被删或换父），用 D_b 反查 before image 将失去证明依据。实现上严格按“before→D_a，after→D_b”执行。

### 9.6 精度优化（只缩小 AK，不影响完备性）

- **列相关性过滤**：若某变化行的 before/after 在别名 X 引用的列集合上 null-safe 相等，则对 X 跳过。证明：Q 只读取引用列，故可把 S_X 定义在引用列投影上，该行对 S_X 无影响。
- **连接值去重**：传播只依赖连接列值，同一值只查一次。
- **NULL 剪枝**：连接列为 NULL 的 image 不会匹配任何父行，直接丢弃（与 SQL `=` 语义一致）。

### 9.7 证明的前提（实现必须保证，测试必须覆盖）

1. 源表主键唯一（CDC Generator 强制）。
2. 传播和下行闭包使用的等值比较与 DuckDB 执行 SQL 时的 `=` 语义相同（同一引擎、同一类型，§10.3）。
3. 分区过滤使用 null-safe 比较（`IS NOT DISTINCT FROM`），而连接传播使用普通 `=`。
4. 上一次提交结果 = `Q(D_a)`（归纳假设）；首次运行和计划指纹变化时强制全量建立基线。
5. D_a、D_b 是同一 manifest 体系中的一致快照，索引与表在同一快照中发布（§11.2）。

---

## 10. Impact Resolver

### 10.1 输入输出

```python
resolve(plan: PipelinePlan, snap_a: Snapshot, snap_b: Snapshot,
        deltas: dict[str, NetDelta]) -> ImpactResult
# ImpactResult: affected_keys (Arrow/DuckDB table of π), per_alias_stats, scan_ledger
```

### 10.2 算法（按深度批量传播）

```
seeds[(X, state)] = 连接列值集合                         # state ∈ {a, b}
for T, Δ in deltas:
    for X in aliases_of(T):
        rel = Δ 过滤掉对 X 引用列无变化的行
        seeds[(X, a)] ∪= proj_up(X, rel.before)          # 子侧连接列（或 anchor 的 π）
        seeds[(X, b)] ∪= proj_up(X, rel.after)
for depth from max_depth down to 1:                       # 自底向上，合并同一父节点的请求
    for X at depth, state in {a, b}:
        V = seeds[(X, state)] 去重、去 NULL
        rows = index_lookup(parent(X), parent_cols(X), V, state)   # 返回父行的 pk、上行连接列、(若为 anchor) π
        seeds[(parent(X), state)] ∪= proj_up(parent(X), rows)
AK = seeds[(A, a)] ∪ seeds[(A, b)]                       # anchor 层的 π 值
```

- 每层查找在 DuckDB 中以 `JOIN … ON 普通等值` 执行，数据来自 §11 的索引按 row group 精确读取。
- 同一 `(节点, 状态)` 的请求在该层合并成一次查找，查找次数 ≤ 2 × 树深度 × 别名数。
- 自关联：`parent` 与 `p` 是不同节点，各自独立传播；同一张表的变化被分发到它的所有别名。

### 10.3 类型与比较语义

- 所有比较在 DuckDB 中完成，列类型取自状态 schema（规范类型）；pyarrow 读取后统一 `CAST` 为规范 DuckDB 类型再参与 JOIN，与全量路径使用相同类型。
- 连接两侧类型必须完全相同（C13）；任何类型差异（包括 INTEGER 与 BIGINT）都判定为不可增量，不依赖隐式转换。

### 10.4 代价护栏

若 `|AK| / |anchor 分区数| > max_affected_ratio`，或估算读取字节 > 全量估算的同一比例，则改走 Full Refresh，报告 `COST_FALLBACK`（这是性能决策，不是正确性决策）。

---

## 11. Relationship Index

### 11.1 定义

一个索引 = 表 T 上的有序窄投影：`(indexed_cols, pk_cols, carry_cols, __seq, __op)`，按 `indexed_cols, pk_cols` 排序，按 key range 切分文件，row group 统计提供 min/max。

- `indexed_cols`：某条边在 T 侧的连接列（非主键时才需要；主键侧用“主键投影索引”）。
- `carry_cols`：向上传播继续需要的列 = T 在其所有别名中“通往父节点的连接列” ∪ （若 T 是某 Pipeline 的 anchor）π 列。
- **主键投影索引**：`indexed_cols = pk`，carry 同上；用于主键侧的父行查找（避免读宽表）以及全量键对账。

需要哪些索引由所有 Pipeline 的别名树推导：
- 向上传播（Impact）：每条边父侧连接列 `P.u`。
- 向下闭包（Join）：每条边子侧连接列 `C.v`；若 T 的 `cluster_by` 以 `C.v` 为前缀，可直接对基础表按统计裁剪，无需索引。

示例 policy_summary 需要：`policy(customer_id)`、`policy(product_id)`、`policy(parent_policy_id)`、`customer(address_id)`（向上）；`coverage(policy_id)`、`payment(policy_id)`（向下，若 coverage/payment 以 policy_id 聚簇则复用基础表）；以及各表主键投影。

### 11.2 与快照一致

- Ingest 在**同一 manifest** 中为每个变化表写出所有索引的 delta 段：before image → tombstone `(old_indexed, pk)`；after image → upsert `(new_indexed, pk, carry)`。读取规则与表相同（每个 `(indexed, pk)` 取最大 `__seq`，丢弃 tombstone）。
- 因此对任意快照 s：`index(T, s) = project(T(D_s))` 由构造保证；`inspect --verify-index` 重新从表投影并逐行对比，测试中每轮执行。
- 新增索引（新 Pipeline 注册）通过 `kind=index_build` 快照发布。旧快照上没有该索引：若某次增量需要在 D_a 上使用不存在的索引，则本次对该表临时扫描构建（记入 ScanLedger 并在 explain 中标记为全表扫描），从下一次起使用正式索引。

### 11.3 查找

`index_lookup(T, cols, V, snapshot)`：
1. 由 manifest 中段级 min/max 过滤段。
2. 读取候选文件的 Parquet footer（记账），以 row group min/max 判断是否可能包含 V 中某值（V 排序后对每个 row group 做区间二分）。
3. 用 pyarrow 只读取选中 row group 的所需列（投影下推），记账 `compressed bytes`。段不可变且被快照 a/b 共享，因此单次运行内 footer 与 row group 由 ScanLedger 缓存：影响定位、闭包、旧结果读取中同一 footer / row group 至多读取并记账一次（Phase 7a 性能修复）。
4. 注册到 DuckDB，与 V 做 semi-join，按 LSM 规则合并。

### 11.4 第一版实现取舍（Phase 4）

- 同一表的所有索引携带相同窄投影：pk ∪ 该表全部关联列 ∪ 锚点分区列，一次查找即可得到下一跳所需列。索引名见下文（含摘要），manifest 记录 key/columns 定义；定义不一致视为缺失。
- 第一版不做段级 min/max（11.3 第 1 步省略），只依赖 footer row group 统计；仅对 ≤64 位有符号整数键剪枝，其他类型读取全部 row group（计入账本）。
- 字节计量为选中列块压缩大小加 footer 大小，属于计算值，不是 OS 实测 IO。
- **值不经 Python**：Impact Resolver 的种子、查找值和结果都保存在 DuckDB 临时表或 Arrow 中，用 SQL 等值连接匹配（与业务 SQL 的比较语义一致），因此 TIMESTAMP_NS、UBIGINT 等类型精确。Python 只在两处使用值：一是剪枝，且仅当键两侧都是 ≤64 位有符号整数时，Python int 才精确；二是展示用的 `keys` 列表。精确的受影响键集为 `key_table`（Arrow）。
- **类型白名单**（config 校验）：BOOLEAN、≤64 位有/无符号整数、FLOAT、DOUBLE、DECIMAL、VARCHAR、BLOB、DATE、TIME、TIMESTAMP、TIMESTAMP_NS、TIMESTAMP WITH TIME ZONE。拒绝 HUGEINT/UHUGEINT，因为 Parquet 没有 128 位整数，DuckDB 写出时有损。INTERVAL、UUID、TIMESTAMP_S/_MS、嵌套类型等也拒绝，直到有 roundtrip 测试覆盖。
- 索引名 = `<table>__<key 以 _ 连接>__<sha256([table, key]) 前 12 位>`，对 (table, key 列表) 单射。同一等值连接中重复使用某列（如 `c.x = p.a AND c.x = p.b`）时，以 `DUPLICATE_JOIN_COLUMN` 拒绝增量。
- Impact Resolver 在以锚点为根的重定向树上逐层上溯：before image 在 a 查，after image 在 b 查。若该快照缺少匹配索引（如新增 Pipeline 之前的快照），回退为表扫描，并在 `table_scans` 中报告，不会静默发生。
- 索引在注册 Pipeline 后的首次 ingest 中全量构建，之后随每个批次以 delta 段维护。键变化或删除时在旧键下写 tombstone。第一版（含 Phase 7）**未实现**索引段的合并压缩，基础表段和结果段同样不压实，`maintain --compact` 以退出码 5 拒绝执行；这是已知限制（见 docs/KNOWN_LIMITATIONS.md），压实留给后续版本，当前没有排期。

---

## 12. Incremental Join Engine

### 12.1 计划

```python
plan = Planner(config, catalog).compile(pipeline)
# plan.incremental_safe, plan.reasons, plan.anchor, plan.partition_key,
# plan.alias_tree, plan.required_indexes, plan.fingerprint, plan.injected_sql
```

### 12.2 下行闭包（在 D_b 上，构造满足引理 1 前提的 D'）

```
S[A] = anchor 中 π ∈ AK 的行（null-safe），经主键/聚簇裁剪读取
for X in 树的先序遍历（从 anchor 的子节点开始）:
    V = S[parent(X)] 在 P.u 上的非 NULL 值
    S[X] = T(D_b) 中 v ∈ V 的全部行             # 经 C.v 索引得到 pk → 按主键读宽行；或按聚簇列直接裁剪
    聚合派生节点：S[X] = 基础表中 v ∈ V 的全部基础行（完整分组）
D'(T) = ⋃_{X 是 T 的别名} S[X]                   # 同表多别名取并集
```

`S[X] ⊇ S_X(AK, D_b)`：因为 S[X] 按等值连接递归、忽略所有残余过滤，正是 §9.1 定义（逐分区并集）。D'(T) ⊆ T(D_b)。引理 1 前提成立。

只读取 Pipeline 引用的列（加主键与连接列），不读宽表无关列。

### 12.3 执行：复用原 SQL

1. 新建独立 DuckDB 连接（`memory_limit`、`temp_directory` 来自配置）。
2. 为每张表 T 注册名为 T 的视图，内容为 D'(T)（类型强制为规范类型；空集也带完整 schema）。
3. 原 SQL 经 AST 改写**只增加一个合取条件**到顶层 WHERE：
   `EXISTS (SELECT 1 FROM __df_affected k WHERE k.c1 IS NOT DISTINCT FROM A.c1 AND …)`
   由于 anchor 不在可空侧，该条件等价于把 σ 下推到 anchor（§8.3），不改变语义。SQL 其余部分（连接、聚合、表达式、CTE）原样保留。
4. 执行得到 `R_new(AK)`；校验：
   - 输出 schema（列名、顺序、DuckDB 类型）与基线全量结果 schema 完全相同，否则 `SCHEMA_MISMATCH` → 全量。
   - 每行 π ∈ AK（防御性断言，失败即内部错误、不提交）。
   - result_key 在 `R_new` 内唯一（§13）。

全量模式：注册覆盖完整快照的视图（DuckDB 直接读 Parquet 段，LSM 合并用窗口函数），执行**未改写**的原 SQL。

### 12.4 拒绝与回退

| 触发条件 | 行为 |
|---|---|
| SQL 不满足 C1–C13 | `fallback: full` → 全量并报告原因码；`fallback: error` 或 `--strict` → 退出码 2，不提交 |
| 无基线提交 / plan_fingerprint 变化 / 表 schema 变化 | 全量（`NO_BASELINE` / `PLAN_CHANGED` / `SCHEMA_CHANGED`） |
| a 被清除或 CDC 缺失 | 全量（`CONSUMER_BEHIND_RETENTION`） |
| 代价护栏 | 全量（`COST_FALLBACK`） |
| 运行中校验失败（schema、π 断言） | 不提交；schema 类问题下一次全量 |

所有决定记录在 `RunResult.decision` 和 commit 的 `mode_executed`、`reasons` 字段中，`explain` 可在不提交的情况下预览。

### 12.5 第一版实现取舍（Phase 5，`engine/runner.py`）

- **D' 只由索引构建**：索引携带投影扩展为 pk ∪ 关联列 ∪ 分区列 ∪ 所有安全 Pipeline 读取的列（由限定后的 SQL 按 SELECT 作用域收集；原 SQL 含 `*` 投影时取全部列）。锚点表另建分区键索引。下行闭包按重定向树的深度升序逐层查找：锚点层用 `IS NOT DISTINCT FROM`（分区键可为 NULL），其余层用普通 `=`。D'(T) 为 T 各别名的 S[X] 的并集（去重），类型强制为规范类型。若引用了 D' 未携带的列，执行会报 binder 错误，而不会产生静默的错误结果。
- **σ 改为后置过滤**：不改写原 SQL，而是在输出上按 π 输出列与 AK 做 null-safe 半连接。π 是锚点列的直接输出且 π ⊆ GROUP BY，因此与 §12.3 的 WHERE 下推等价，同时省去 AST 改写。
- **沙箱**：业务 SQL 在独立连接中执行。输入先物化为与配置表同名的表，然后设置 `enable_external_access=false` 和 `lock_configuration=true`。含 `EXTERNAL_TABLE_FUNCTION` 的 SQL 在任何模式下都不执行。全量回退同样在沙箱中执行。
- **结果编码**：输出类型须在存储白名单内。HUGEINT/UHUGEINT（如 `SUM(BIGINT)`）存为 DECIMAL(38,0)，读取时解码；超出范围时运行失败（退出码 4），不会有损写入。其他类型拒绝（`RESULT_TYPE_UNSUPPORTED`）。
- **结果存储**：结果按 result_key 做 LSM，段按 π 排序。增量运行读取 R_old(AK) 时复用索引读取器，按整数 π 剪枝；全量运行写新 base 段。
- **提交**：变更日志（`__commit, __op, __image`）、结果段和输入进度在同一个 consumer commit 中发布。sink 在提交之后执行，采用幂等文件名，可补投。
- **代价护栏**：|AK| / 锚点表行数与 `max_affected_ratio` 比较，比值为 1 时关闭护栏。这是估算，不是分区精确计数。
- **结果 schema 变化**：本次提交的变更日志只含插入，并标记 `reset`，重放从最近一次 reset 开始。

---

## 13. Result Diff

### 13.1 语义

- **结果键**：`result_key` 必须在每次结果中唯一。重复键 → `DUPLICATE_RESULT_KEY`（退出码 4），本次不提交并输出样例键；全量与增量同样检查。
- **NULL**：结果键比较与值比较均为 null-safe（NULL 等于 NULL）。结果键允许包含 NULL（作为一个确定值）。
- **类型**：值比较按规范 DuckDB 类型逐列 `IS NOT DISTINCT FROM`；DECIMAL 精确比较。**浮点不做按位比较**，统一采用 DuckDB 的 `IS NOT DISTINCT FROM` 语义：`-0.0` 与 `0.0` 相等，所有 NaN 彼此相等。因此结果值只在 `0.0 ↔ -0.0` 之间变化，或在不同 NaN 位模式之间变化时，记为 No Change，不产生 Update。验收对拍（§18.1）使用同一语义。浮点列不得出现在 result_key 或 π 中（C7）。列类型变化视为 schema 变化，不在 diff 中静默转换。
- 分类：只在新 → Insert；只在旧 → Delete；两侧都在且有列不同 → Update（带 before/after）；全部相同 → No Change（只计数，不写日志）。

### 13.2 计算

增量：`R_old(AK)` = 结果表中 π ∈ AK 的行（结果表按 π 聚簇，裁剪读取）；与 `R_new(AK)` 在 result_key 上 full outer join。由于 π ⊆ κ 且两侧都只含 AK 分区，π 移动（例如分组键变化）会自然表现为旧分区的 Delete + 新分区的 Insert。
全量：与整个旧结果做 full outer join。

### 13.3 变更日志、幂等与重放

- 每次提交写一个变更日志文件：`__commit, __op(I/U/D), __image(B/A), 结果列...`，与结果 delta 段一起由 commit 文件引用。
- 幂等：给定 `(R_prev, D_b)`，diff 结果确定；重试重新计算得到相同内容；只有 put_if_absent 成功的那一份被引用。
- 重放：从空表依次应用所有提交的变更日志（I 插入、U 替换、D 删除）必须等于当前结果表，也等于 `Q(D_b)`；测试每轮验证。
- 全量与增量提交混合时，日志连续（全量也产出相对上一结果的 diff）。

---

## 14. 提交边界与运行状态机

### 14.1 Pipeline commit 文件

```json
{
  "commit_id": 7, "parent_commit": 6, "pipeline": "policy_summary",
  "input_snapshot": 42, "previous_input_snapshot": 39,
  "plan_fingerprint": "sha256:…", "mode_requested": "incremental", "mode_executed": "incremental",
  "reasons": [], "affected_keys": 17,
  "result": {"schema": {...}, "segments": [...]},
  "changes": {"path": "changes/changes-7-….parquet", "inserts": 2, "updates": 14, "deletes": 1, "no_change": 0},
  "metrics": {...}, "checksum": "sha256:…"
}
```

**提交边界**：`commit-K` 文件是结果版本与消费进度（`input_snapshot`）的唯一事实来源，二者在同一次 `put_if_absent` 中原子发布：
- 不存在“结果已更新但进度未前进”（会重复应用）或“进度已前进但结果未更新”（会跳过变更）的中间状态。
- 下次运行的起点永远读取最新有效 commit 的 `input_snapshot`。

### 14.2 失败恢复矩阵

| 崩溃点 | 磁盘状态 | 重试行为 | 结果 |
|---|---|---|---|
| 任一 link 结果未知 | 不确定 | 按 §6.4 读取 final 判定 | 不重复发布 |
| ingest 写数据文件中 | 孤儿文件 | 从相同水位重新抽取 | 等同未运行 |
| ingest manifest link 后 | 新快照已发布 | 下一轮从新水位开始；回看窗口重读被 §7.2 消解 | 无重复变更 |
| run 计算/写段中 | 孤儿文件 | 从同一 a 重算 | 等同未运行 |
| run commit link 后、sink 投递前 | 结果已提交 | sink 根据 progress 补投 commit-K（文件名按 commit_id 幂等，put_if_absent） | 至少一次投递 + 幂等文件 = 每个 commit 恰好一个输出文件 |
| 并发同 Pipeline | 一个 commit 胜出 | 失败方幂等判定或报冲突 | 无双写 |

故障注入测试通过包装 StorageProvider，在第 N 次写/link 后抛异常，覆盖每一个崩溃点（§18）。

### 14.3 Sink 契约

Sink 只消费已提交的变更日志，进度存于 `sinks/<sink>.progress.json`（最后投递的 commit_id）。投递以 `commit_id` 为幂等键；本地文件 sink 输出 `changes-<commit_id>.parquet`，已存在则跳过。Sink 失败不回滚结果提交，下次运行补投。

---

## 15. 扫描量模型与可验证性

### 15.1 ScanLedger

所有状态读取都经过 `state.reader`，它把每次读取登记为：`(purpose, table/index, file, row_group, columns, compressed_bytes, rows)`，并单独登记 footer 读取字节。

- **增量路径**：由我们决定读哪些 row group，并通过 pyarrow 只读取这些 row group 的所需列；账本数值 = Parquet 元数据中被选 row group、所需列的列块压缩大小之和加 footer 大小。这是**元数据推导值**，不是 OS 实测 IO（不含页缓存、预读、文件系统开销）；它精确反映“读取层请求了哪些列块”，row group 数为实际选中的数量。
- **全量路径**：DuckDB 直接读 Parquet；账本按 Parquet 元数据计算“查询引用列在全部 row group 上的压缩字节”。无过滤全量查询会读取全部 row group，因此该值是**元数据推导值**，报告中如此标注。
- 两条路径使用同一口径（引用列的列块压缩字节），可直接比较。
- 补充校验：Linux 上可选读取 `/proc/self/io` 的 `read_bytes` 作为 OS 级旁证；macOS 不可得，报告中列为缺失指标。

### 15.2 小增量路径的读取上界（设计预期，须实测）

一次增量运行读取的 row group 数大致受以下约束：
- CDC：(a,b] 内每张变化表的 CDC 文件（大小 ∝ |Δ|）。
- 向上传播：每层每个 `(节点, 状态)` 读取包含查询值 V 的 row group；按 indexed_cols 排序后，|V| 个值至多命中 `|V| + 跨 row group 的长值域` 个 row group。
- 下行闭包：与 AK 相关的行；当子表按父键聚簇（如 coverage 按 policy_id）时命中 row group ≈ 受影响父键的分布范围。
- 结果：结果表按 π 聚簇，命中 ≈ |AK| 相关 row group。

测试断言（Phase 4/5）：在确定性布局下，单行变更时每张表/索引读取的 row group 数 ≤ 设定小常数，且远小于该表总 row group 数；Benchmark 报告各规模下的实测比例。

### 15.3 会发生全量扫描（或接近全量）的条件

1. `run --mode full`、首次运行、计划/Schema 变化、落后于保留窗口、SQL 不安全回退、代价护栏回退。
2. `full_key_reconcile`：读取源端完整键集（源端成本）+ 状态主键投影索引（窄，全量）。
3. `change_tracking: full_snapshot` 的源表：每批读取源全表与状态全表。
4. 源端不支持时间戳谓词下推（CSV）：抽取需读取整个源文件（源端成本；Parquet 源依赖其 ts 统计裁剪）。
5. 所需索引在旧快照 D_a 不存在（§11.2）：对该表临时扫描。
6. 数据布局导致裁剪失效：键值在文件间随机分布（例如子表未按父键聚簇且无对应索引，或聚簇被大量乱序 delta 稀释），此时 row group 级 min/max 无法排除，账本会如实显示接近全量。
7. 热点倾斜：单个父键扇出极大（如某客户拥有大量保单），受影响分区本身就很大。
8. 压实：维护任务读取被触及的 base 文件（不属于增量计算路径，单独计量）。

---

## 16. SPI 与对外接口

### 16.1 StorageProvider

```python
class StorageProvider(Protocol):
    def open_input(self, path: str) -> pyarrow.NativeFile          # 随机读（Parquet footer / row group）
    def write_new(self, path: str, data: bytes | Callable) -> None  # 目标不得已存在（UUID 文件名）
    def put_if_absent(self, path: str, data: bytes) -> bool         # 原子；False 表示已存在
    def read_bytes(self, path: str) -> bytes
    def list(self, prefix: str) -> list[FileInfo]                   # path, size, mtime
    def delete(self, path: str) -> None
    def local_path(self, path: str) -> str | None                   # 本地实现给 DuckDB 直读用
```

本地实现：`put_if_absent` = 写临时文件 + fsync + `os.link` + 目录 fsync。未来 S3（`If-None-Match: *` 条件写）、ADLS（`If-None-Match` 条件创建）实现同一语义，无需改核心。

### 16.2 Source / Sink（实现：`connectors/files.py`、`connectors/sinks.py`）

```python
class Source(Protocol):                       # 第一版简化：暴露完整当前内容的 SQL
    def relation_sql(self, con) -> str        # 列 = 表 schema（规范类型）；时间窗由 CDC Generator 在 DuckDB 内施加
    def keys_sql(self, con) -> str            # 完整主键集（FullKeySet），在增量抽取之后求值

class Sink(Protocol):
    def deliver(self, ctx: SinkContext) -> list[str]   # ctx = (store, pipeline, 已提交的 consumer progress)
                                                      # 按 commit_id 幂等；已存在且相同 = 跳过，不同 = 冲突错误
register_sink("type", factory)                # factory(spec, target_dir) -> Sink；该 type 随即可用于 YAML
```

第一版实现：`FileSource`（CSV / Parquet glob，`Ingestor(sources=...)` 可注入自定义 Source）、`ParquetChangesSink`（每个 commit 一个变更日志副本）、`ParquetSnapshotSink`（最新 commit 的完整结果）。Sink 在 consumer commit 之后执行，失败只报告、不回滚提交，下次运行补投（at-least-once + 幂等文件名）。原设计中的 `capabilities/extract_window` 细粒度 Source 接口与 entry point 自动发现未实现（见 Known Limitations）。

### 16.3 Runtime SPI（实现：`runtime.py`）

```python
@dataclass(frozen=True)
class RunRequest: project, action("ingest"|"run"), mode, pipeline, ingest, strict, to_snapshot, verify, confirm_mass_delete

class Runtime(Protocol):
    name: str
    def invoke(self, request: RunRequest) -> dict   # JSON 可序列化报告；错误以 DeltaFlowError 抛出
register_runtime("name", factory); get_runtime("local")
```

`LocalRuntime` 在当前进程调用 `Project`（ingest → run → 可选 verify），CLI 的 `ingest`/`run` 经 `--runtime NAME`（默认 `local`）走该 SPI，SDK 可直接 `get_runtime().invoke(RunRequest(...))`。Runtime 不包含任何计算逻辑，因此结果、提交语义与退出码与运行环境无关。未来 Azure Functions / Docker / Kubernetes 适配器只需把触发事件转换为 `RunRequest`、提供 StorageProvider 与临时目录（见 [docs/AZURE_ADAPTER_PLAN.md](docs/AZURE_ADAPTER_PLAN.md)）。

### 16.4 Python SDK（实现）

```python
from deltaflow import Project, RunRequest, get_runtime
proj = Project.load("demo")                       # 目录或 deltaflow.yaml
proj.validate(strict=False)
proj.plan("summary")
proj.ingest()                                     # {snapshot_id, committed, tables{I/U/D,...}}
proj.run("summary", mode="incremental")           # {name: RunResult}
proj.explain("summary")                           # 预演，不写入
proj.result_rows("summary")
proj.verify_results()
proj.inspect("pipelines")
get_runtime("local").invoke(RunRequest(project="demo", mode="incremental", verify=True))
```

### 16.5 CLI（设计时的命令表；实现与参数以 [docs/CLI_USAGE.md](docs/CLI_USAGE.md) 为准，`validate --data` 未实现，另有 `generate`）

| 命令 | 作用 |
|---|---|
| `deltaflow init [--example insurance] [DIR]` | 生成项目骨架、示例配置/SQL、模拟数据生成脚本 |
| `deltaflow validate [--data] [--strict]` | 配置、SQL、一致性检查；`--data` 做数据约束报告 |
| `deltaflow plan [PIPELINE]` | 编译计划：别名树、anchor/π、安全结论与原因码、所需索引、指纹 |
| `deltaflow explain PIPELINE [--to-snapshot N]` | 针对当前进度预演一次运行，不提交 |
| `deltaflow run --mode full\|incremental [--pipeline P] [--no-ingest] [--to-snapshot N] [--strict] [--verify]` | 默认先 ingest 再运行全部（或指定）Pipeline；`--verify` 额外全量对拍 |
| `deltaflow inspect [snapshots\|pipelines\|storage] [--verify-index]` | 状态检查 |
| `deltaflow benchmark [--matrix FILE] [--repeat N] [--out DIR]` | 运行基准并输出报告 |
| 附加：`deltaflow ingest`、`deltaflow maintain [--compact] [--expire] [--gc]` | 单独入库；压实与清理 |

所有命令支持 `--project DIR` 与 `--json`（机器可读输出）。

---

## 17. 错误模型与退出码

| 退出码 | 类别 | 例 |
|---|---|---|
| 0 | 成功（含已报告的回退） | |
| 1 | 配置/SQL 校验错误 | 未知列、YAML 错误 |
| 2 | 增量被拒绝（strict 或 `fallback: error`） | `SUBQUERY` |
| 3 | 并发提交冲突 | `COMMIT_CONFLICT` |
| 4 | 数据契约违反 | CDC 冲突、主键 NULL、删除比例超限、结果键重复 |
| 5 | 内部错误/不变式断言失败 | π ∉ AK |

任何非 0 退出都保证没有发布新的 manifest 或 commit（数据文件可能成为孤儿，由 GC 清理）。

---

## 18. 验证计划

### 18.1 参照实现（独立于增量引擎）

测试中的 Oracle 不经过 DeltaFlow 状态：直接用 DuckDB 读取**源数据当前内容**（由数据生成器维护的“真相表”），执行原始业务 SQL，得到参照结果。比较内容：
1. Schema：列名、顺序、DuckDB 类型。
2. 多重集合相等：`(R EXCEPT ALL Ref)` 与 `(Ref EXCEPT ALL R)` 均为空，且行数相等（覆盖重复行与 NULL，EXCEPT ALL 对 NULL 按相同处理）。
3. 结果键唯一性。
4. 变更日志重放 = 当前结果。
5. 影响集审计：`真实变化分区 = {k : Ref_a|_k ≠ Ref_b|_k}`，断言 `真实变化分区 ⊆ AK`（直接检验定理 2），并记录精度 |真实|/|AK|。

### 18.2 随机多轮一致性测试

- 固定种子的模拟保险数据生成器（Policy、Customer、Coverage、Payment、Product、Address，含 parent_policy_id 自关联、NULL 外键、孤儿外键、DECIMAL 金额、可配置 Zipf 倾斜）。
- 每轮随机选择若干表同时执行插入、更新（含外键迁移、分区键变化、只改无关列、改回原值）、物理删除（含删除父行、删除最后一个子行）、重复投递同一增量文件、同时间戳行、回看窗口内迟到行。
- 每轮：ingest → 各 Pipeline 增量 run → 与 Oracle 比较；另一 Pipeline 每 k 轮运行一次（不同消费进度）；部分轮次分段追赶与一步追赶对拍。
- 参数化：种子 × 轮数 × 变化比例，CI 用小规模，本地用较大规模。

### 18.3 确定性边界用例（每个独立测试）

| 场景 | 用例 |
|---|---|
| 任意关联表变更 | 对别名树每个节点各改一行 |
| 外键变化 | coverage 换 policy；policy 换 customer；customer 换 address |
| 多层关联 | address → customer → policy 链上的变化 |
| 自关联 | 父保单字段变化、父指针变化、父保单删除 |
| 多表同时变化 | §9.5 表中的组合用例 |
| LEFT JOIN 匹配变化 | 0→1、1→0、NULL 外键→有值、值→NULL、孤儿外键→补上父行 |
| 一对多聚合 | 子行增删改、HAVING 边界、派生表 WHERE 过滤列变化 |
| 物理删除 | 对账删除、删除比例护栏触发、删除后重新插入 |
| 重复增量 | 同一批重复 ingest 不产生变化 |
| CDC 语义 | 同时间戳、批内重复、版本冲突报错、陈旧行忽略、迟到行在对账后修复 |
| 失败恢复 | 在 ingest/run 每个写入点注入故障后重试，结果与无故障路径一致，变更日志无重复 |
| 并发 | 两个进程同时提交同一快照号/提交号 |
| 多 Pipeline | 共享状态、不同进度、保留策略保护与超限后全量 |
| 不支持的 SQL | 每个原因码至少一个用例：回退全量结果正确且报告原因；strict 模式退出码 2 且无提交 |
| 索引一致性 | 每轮 `verify-index` |
| 低扫描量 | 单行变更时 ScanLedger 中各对象 row group 数 ≤ 阈值 |

### 18.4 测试灵敏度检查

为证明测试能发现遗漏，提供仅测试启用的“故障变体”（例如跳过 before image 传播、只在 D_b 反查、下行闭包不取完整子行），断言随机测试在这些变体下**会失败**。

---

## 19. Benchmark 方法（Phase 7 执行）

> 实现与设计的差异：实际矩阵为基线（1e5 policy、1%、6 表、均匀）上逐个改变一个因素（规模 1e4/1e6、比例 0.1%/10%、表数 3/12、倾斜 skewed），共 8 场景；每次刷新重复 3 次；计时边界是 `PipelineRunner.run` 调用本身。完整口径与结果见 [docs/BENCHMARK_REPORT.md](docs/BENCHMARK_REPORT.md)。下文为原设计。

- **变量**：存量规模（如 policy 1e4 / 1e5 / 1e6 及按比例的子表）、增量比例（0.01% / 0.1% / 1% / 10%）、关联表数量（3 / 6 / 12，通过追加维表构造）、倾斜（均匀 / Zipf s=1.1 / 1.5）。
- **指标与口径**：

| 指标 | 测量方式 | 类别 |
|---|---|---|
| Full / Incremental Refresh Duration | `time.perf_counter`，边界：读取 manifest 起到 commit 发布止；ingest 单独计时；分阶段（CDC 组合、Impact、闭包、执行、Diff、提交） | 实测 |
| Peak Memory | 每个用例独立子进程，`resource.getrusage(RUSAGE_SELF).ru_maxrss`（macOS 字节、Linux KB，统一换算） | 实测（进程级） |
| Scanned Bytes | ScanLedger：增量与全量均为 Parquet 元数据推导的列块压缩字节（§15），非 OS 实测 IO；row group 读取数为实际选中数 | 推导（报告中标注）；OS 级 IO 仅 Linux 可选旁证，否则列为缺失 |
| Temporary Disk Usage | 后台线程采样 temp 目录大小取峰值 | 实测（采样，可能漏掉短峰值） |
| Storage Overhead | 状态目录总字节 / 源数据 Parquet 字节；分项：base、delta、CDC、索引、结果 | 实测 |
| Affected Key Count | |AK| 与真实变化分区数 | 实测 |

- 每用例重复 N 次（默认 5），报告中位数、最小、最大；首轮冷启动单独标注。
- 每次增量运行后执行与全量的一致性检查，检查结果写入报告。
- 报告包含：硬件、OS、Python/DuckDB/pyarrow/sqlglot 版本、数据参数、种子、复现命令；无法测量的指标标注“缺失”，不估填。

---

## 20. 已知限制、风险与待评审问题

### 20.1 已知限制（第一版）
- SQL 子集有限：无子查询、窗口函数、UNION、RIGHT/FULL JOIN、递归层级、全局聚合的增量；派生聚合只能是单表、叶子节点。
- 不支持浮点 SUM、任何 AVG、GROUPING SETS/ROLLUP/CUBE 的增量（会回退或拒绝）；连接列类型必须完全一致。
- 迟于回看窗口的内容更新只能由 full_snapshot 对账修复，完整键集只能发现删除与缺失键。
- 在线 GC 禁用，只能离线独占执行；不执行 GC 时存储持续增长。
- 只提供批次净变化，不提供日志级 CDC。
- Schema 固定；变化需重建状态。
- 单写者语义依赖乐观并发，高频并发 ingest 会产生重试。
- 分区重算粒度为 π；热点分区（极大扇出）重算成本高。

### 20.2 风险
- **DuckDB/pyarrow 类型映射差异**（时间戳精度、时区、DECIMAL 精度）可能导致增量与全量 schema 不一致：通过规范类型强制 CAST 与 schema 校验兜底，Phase 2 优先做类型往返测试。
- **sqlglot 对 DuckDB 方言的覆盖**：解析或限定失败时一律视为不可增量（安全侧），但可能导致误拒。
- **row group 裁剪效果依赖数据布局**：若实测裁剪率差，将调整默认聚簇与 row group 大小，并在报告中如实呈现。
- **小文件膨胀**：高频小批次产生大量 delta 段；依赖压实，需在 Benchmark 中测量压实成本。
- 本地文件系统的 `os.link` 在少数文件系统（如部分网络盘）上不可用：检测后报错，不降级为非原子写。

### 20.3 请 Codex 重点审查
1. 定理 2 证明第 4 步（最小 j 论证）与派生聚合节点的推广是否严密。
2. C6 inner core 规则与 §8.3 重定根论证是否覆盖所有 INNER/LEFT 混合形态。
3. 离线独占 GC（§6.8）的操作约束与发布前锁检查是否足够；未来在线 GC 需要外部租约/锁服务，留作后续设计。
4. §7 CDC 语义中陈旧行、tombstone 与重新插入规则是否满足业务预期。

---

## 21. 阶段映射

| 阶段 | 交付 |
|---|---|
| 2 | pyproject、包骨架、StorageProvider 本地实现、配置/SQL 解析与子集检查（C1–C13、原因码）、CLI 框架（init/validate/plan）、类型往返测试 |
| 3 | 段与 manifest、提交协议、CDC Generator、删除对账、保留/GC/pin、共享消费、故障注入与并发测试 |
| 4 | 别名树、Relationship Index（构建/维护/校验/查找）、Impact Resolver、影响集审计测试 |
| 5 | 下行闭包、SQL 改写与执行、Result Diff、提交与 sink、回退决策、explain/run/inspect |
| 6 | 随机多轮一致性测试、全部边界用例、灵敏度检查 |
| 7 | Benchmark、报告、README、CLI Usage、Example Pipeline、Known Limitations、Azure Adapter 集成计划 |
