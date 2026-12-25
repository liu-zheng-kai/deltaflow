# DeltaFlow

DeltaFlow 是基于 DuckDB 的增量数据计算框架，配置驱动（YAML + SQL）、本地优先、不绑定任何云平台。它复用原有的全量业务 SQL，在共享的版本化状态上只重算受影响的业务键。目标场景是：大存量、小增量、十几张表的复杂关联。

**状态：第一版（Phase 1–7）。** 核心引擎、CLI、Python SDK、本地文件/Parquet 连接器，以及 Storage、Source、Sink、Runtime 四个 SPI 已经实现。正确性：每轮增量刷新结果都与独立全量参照一致（全套测试和基准的每次刷新都做了校验）。**性能：在已测的全部场景中，增量刷新都慢于全量刷新**，详见 [Benchmark Report](docs/BENCHMARK_REPORT.md)。

## 文档导航

| 文档 | 内容 |
|---|---|
| [ARCHITECTURE.md](ARCHITECTURE.md) | 架构设计：数据流、契约、正确性证明、SQL 子集、失败恢复、SPI |
| [docs/CLI_USAGE.md](docs/CLI_USAGE.md) | 全部命令、参数、输入输出、错误与退出码、完整流程 |
| [docs/BENCHMARK_REPORT.md](docs/BENCHMARK_REPORT.md) | 实测报告：口径、环境、各场景结果、优化前后对比、局限 |
| [docs/KNOWN_LIMITATIONS.md](docs/KNOWN_LIMITATIONS.md) | 已知限制 |
| [docs/AZURE_ADAPTER_PLAN.md](docs/AZURE_ADAPTER_PLAN.md) | 下一阶段 Azure Adapter 集成计划 |
| [docs/IMPLEMENTATION_NOTES.md](docs/IMPLEMENTATION_NOTES.md) | 各阶段实现取舍与测试覆盖对照表 |
| [examples/](examples/) | `insurance/` 配置模板、可执行的 `quickstart.sh`（CLI）和 `sdk_example.py`（SDK） |

## 安装（项目本地环境）

在项目根目录执行：

```bash
uv venv .venv
uv pip install --python .venv/bin/python -e ".[test]"
.venv/bin/pytest -q
.venv/bin/deltaflow --version
```

不使用 uv 时可以改用：`python3 -m venv .venv && .venv/bin/pip install -e ".[test]"`。

需要 Python 3.11 或更高版本。没有任何云依赖。依赖版本在 `pyproject.toml` 中固定，以下是实测验证过的版本：

| 依赖 | 版本 |
|---|---|
| Python（验收与基准环境） | 3.12.15 |
| duckdb | 2.0.1 |
| pyarrow | 27.0.0 |
| sqlglot | 30.41.0 |
| pyyaml | 6.0.5 |
| pytest（仅测试） | 9.2.0 |

最终验收：全套 290 passed。

## 支持级别

- **增量刷新**：只在 SQL 落在可证明安全的子集（C1–C13，见 [ARCHITECTURE.md](ARCHITECTURE.md) §8）内时执行。
- **全量刷新**：其余 SQL 按配置回退全量（并报告原因），或拒绝执行（`--strict` / `fallback: error`）。
- **从不执行**：读取外部数据的 SQL。

在已测场景中，增量刷新的结果正确，但比全量慢。是否适合生产，取决于你自己的规模和影响面，请先用 `deltaflow benchmark` 实测。

## 快速开始

### CLI

```bash
sh examples/quickstart.sh demo
```

脚本依次执行：生成模拟保险数据 → validate、plan → 全量基线 → 施加 1% 增量 → ingest → explain → 增量 run 加 `--verify` → inspect 校验。各命令的说明见 [CLI Usage](docs/CLI_USAGE.md)。

### Python SDK

```bash
.venv/bin/python examples/sdk_example.py demo_sdk
```

```python
from deltaflow import Project, RunRequest, get_runtime
get_runtime("local").invoke(RunRequest(project="demo", mode="incremental", verify=True))
proj = Project.load("demo")
plan = proj.plan("summary")
preview = proj.explain("summary")
rows = proj.result_rows("summary")
```

## 工作原理（概要）

1. **CDC Generator**：按时间戳窗口抽取增量，与历史状态比较，生成 I/U/D 及前后镜像；通过完整键对账识别物理删除。
2. **Shared State**：不可变的 Parquet 段加快照 manifest，用条件写发布。多个 Pipeline 共享同一份状态，各自推进消费进度。
3. **Dependency Graph 与 Impact Resolver**：根据 SQL 和配置的关系构建别名树。before 镜像在旧快照中反查，after 镜像在新快照中反查，得到受影响的分区键。
4. **Relationship Index**：与快照一致的窄排序索引，支持 row group 裁剪，读取量记入账本。
5. **Incremental Join**：在受影响分区的闭包上，于沙箱中执行原始 SQL。无法证明安全时回退全量并报告原因，或按配置拒绝执行。
6. **Result Diff 与提交**：输出 I/U/D/NoChange，结果与消费进度在一次提交中一起发布；sink 幂等交付。

## SPI 扩展点

| SPI | 接口 | 第一版实现 |
|---|---|---|
| StorageProvider | `deltaflow.storage.base.StorageProvider` | `LocalStorageProvider` |
| Source | `deltaflow.connectors.Source` | `FileSource`（CSV / Parquet） |
| Sink | `deltaflow.connectors.Sink`，`register_sink` | `parquet_changes`、`parquet_snapshot` |
| Runtime | `deltaflow.Runtime`，`register_runtime`，CLI `--runtime` | `LocalRuntime` |

## 退出码

0 成功；1 配置/SQL/用法错误或校验不一致；2 增量被拒绝；3 提交冲突；4 数据契约违反；5 内部错误或未实现。详见 [CLI Usage](docs/CLI_USAGE.md)。
