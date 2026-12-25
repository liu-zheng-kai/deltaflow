# CLI Usage

安装后可执行文件为 `deltaflow`（或使用 `python -m deltaflow`）。项目本地的入口是 `.venv/bin/deltaflow`。

## 通用约定

- `--project DIR|FILE`：项目目录或 `deltaflow.yaml`，默认为当前目录。
- `--json`：在 stdout 输出机器可读的 JSON。出错时在 stderr 输出 `{"error": code, "messages": [...]}`。
- 退出码：

| 码 | 含义 |
|---|---|
| 0 | 成功（已报告的全量回退也算成功） |
| 1 | 配置、SQL 或用法错误；`--verify` 或 `inspect --verify*` 发现问题 |
| 2 | 增量被拒绝（`--strict` 或 `fallback: error`） |
| 3 | 提交冲突或维护锁被占用 |
| 4 | 数据契约违反（CDC 冲突、主键为 NULL、删除比例超限、结果键重复、类型越界）；`benchmark` 存在不正确的结果 |
| 5 | 内部错误或未实现（`maintain --compact`） |

任何非 0 退出都不会发布新的 manifest 或 commit。

## 命令

### `deltaflow init [DIR] [--example insurance] [--force]`

从模板复制示例配置和 SQL（`deltaflow.yaml`、`pipelines/*.sql`）。复制前先检查所有目标路径；如有已存在文件，未加 `--force` 时报错（退出码 1）且不写入任何内容。模板**不含数据**。需要可运行的数据时请用 `generate`。

### `deltaflow generate DIR [--scale N] [--tables 3|6|12] [--skew uniform|skewed] [--seed S] [--increment RATIO]`

生成一个可直接运行的模拟保险项目：配置、`pipelines/summary.sql` 和版本 1 的 Parquet 源数据。`DIR` 必须不存在或为空。

加上 `--increment RATIO`（取值 (0,1]）时，对已有项目的源数据施加一次插入、更新和删除。参数必须与生成时的标记文件 `.deltaflow-bench.json` 一致，否则拒绝。

### `deltaflow validate [--strict]`

校验配置、SQL 子集（C1–C13）以及配置与 SQL 的一致性。输出每个 Pipeline 是否可增量及原因码。`--strict` 把警告视为错误。校验不通过时退出码为 1。

### `deltaflow plan [PIPELINE]`

输出编译后的计划：anchor、分区键 π、别名树（边类型和连接列）、所需索引、原因码、警告和计划指纹。

### `deltaflow ingest [--confirm-mass-delete TABLE ...] [--runtime NAME]`

读取源数据，通过 CDC 和完整键对账生成新快照，并维护 Relationship Index。数据没有变化时不提交。删除比例超过 `max_delete_ratio` 时退出码为 4；`--confirm-mass-delete TABLE` 只对本次运行的该表放行。

### `deltaflow run --mode full|incremental [--pipeline P] [--no-ingest] [--to-snapshot N] [--strict] [--verify] [--confirm-mass-delete T] [--runtime NAME]`

默认先执行 ingest，`--no-ingest` 则跳过。然后把每个（或指定的）Pipeline 从它自己的进度 `a` 刷新到快照 `b`（最新快照，或 `--to-snapshot` 指定的快照）。

- `incremental` 无法安全执行时会回退全量，原因写入 `reasons`：`UNSAFE_SQL:*`、`NO_BASELINE`、`PLAN_CHANGED`、`CONSUMER_BEHIND_RETENTION`、`COST_FALLBACK`、`SCHEMA_MISMATCH`。没有新快照时报告 `NO_NEW_SNAPSHOT`，不提交，但会补投 sink。
- `--strict`：SQL 不可增量时拒绝执行（退出码 2），不回退。
- `--verify`：提交后用独立的全量计算对拍，不一致时退出码为 1。
- `--runtime`：选择 Runtime SPI 的实现，默认 `local`；未知名称的退出码为 1。

输出内容：每个 Pipeline 的执行模式、快照区间、commit、I/U/D、`affected_keys`、行数、回退原因、表扫描和 sink 错误。

### `deltaflow explain PIPELINE [--mode full|incremental] [--to-snapshot N]`

完整预演一次运行，但不写入任何内容。输出执行决定、原因、影响键数、变更计数，以及按用途分列的扫描账本（文件数、row group 读取数/总数、字节数）。

### `deltaflow inspect [snapshots|consumers|storage|pipelines] [--verify] [--verify-index] [--verify-results]`

查看状态。`pipelines` 列出各 Pipeline 的 commit、输入快照、落后快照数、上次的变更和结果大小。三个校验选项：

- `--verify`：检查 manifest 校验和与文件引用；
- `--verify-index`：比较索引与表投影；
- `--verify-results`：对全部 Pipeline 做全量对拍。

任一校验发现问题时退出码为 1。

### `deltaflow maintain [--expire] [--gc] [--offline] [--compact]`

离线执行快照过期和 GC，过程中持有 `_MAINTENANCE.lock`。`--compact` 未实现，退出码为 5。

### `deltaflow benchmark [--matrix default|quick|FILE.yaml] [--repeat N] [--out DIR]`

运行性能基准，每次测量在独立子进程中进行，每次刷新都做正确性校验。输出写入 `DIR`，默认为 `benchmarks/runs/<UTC>`，必须是新目录或空目录。产物为 `env.json`、`cases.json`、`raw.jsonl`、`summary.json`。存在不正确的结果时退出码为 4。口径说明见 [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)。

## 完整流程

可执行脚本见 [`examples/quickstart.sh`](../examples/quickstart.sh)：

```bash
deltaflow generate demo --scale 2000 --tables 6 --seed 7
deltaflow validate --project demo && deltaflow plan --project demo
deltaflow run --project demo --mode full                      # 快照 1 + 全量基线
deltaflow generate demo --scale 2000 --tables 6 --seed 7 --increment 0.01
deltaflow ingest --project demo                               # 快照 2
deltaflow explain summary --project demo                      # 预演
deltaflow run --project demo --mode incremental --no-ingest --verify
deltaflow inspect pipelines --project demo
deltaflow inspect --project demo --verify --verify-index --verify-results
```
