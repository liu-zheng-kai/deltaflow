# 下一阶段：Azure Adapter 集成计划

> 本文只是计划，**一行 Azure 代码都没有实现**，也没有引入任何 Azure 依赖。核心包继续保持云无关；Azure 支持将以独立的可选包（例如 `deltaflow-azure`）交付，并通过现有的三个 SPI 接入。

## 1. 接入点（已在第一版就绪）

| SPI | 现有接口 | Azure 实现 |
|---|---|---|
| StorageProvider（`storage/base.py`） | `write_new`、`put_if_absent`、`read_bytes`、`exists`、`list`、`delete`、`open_input`、`local_path` | `AdlsStorageProvider`（ADLS Gen2 / Blob） |
| Source（`connectors/files.py`） | `relation_sql`、`keys_sql`；`Ingestor(sources=...)` 可注入 | ADLS Parquet/CSV Source；后续增加 Cosmos DB、Oracle Source |
| Sink（`connectors/sinks.py`） | `deliver(SinkContext) -> list[str]`，`register_sink` | ADLS Parquet sink；可选 Event Grid 通知 |
| Runtime（`runtime.py`） | `invoke(RunRequest) -> dict`，`register_runtime` | `AzureFunctionsRuntime` |

## 2. 关键语义映射

1. **原子发布（正确性关键）**：`put_if_absent` 映射为 Blob 条件写入 `If-None-Match: *`。返回 409/412 时视为“已存在”，返回 False。manifest 和 consumer commit 的唯一性完全依赖这一点，必须有并发测试证明两个写者只有一个成功。
2. **`write_new`**：使用 UUID 文件名配合条件创建；如果目标已存在，属于不变式被破坏，应报错。
3. **`open_input`**：提供支持范围读取的随机访问文件，用于 Parquet footer 和 row group 的读取。row group 缓存的语义保持不变。
4. **`local_path`**：返回 `None`。凡是 DuckDB 直接读 Parquet 的路径（全量扫描、`result_sql`），都需要改为以下两种方式之一：
   - 下载到实例临时目录；
   - 使用 DuckDB 的 `azure` 扩展。

   这是**目前唯一的核心改动点**，需要先在核心中把“本地路径”抽象为“可读 URL 或临时副本”，并补测试。注意：业务 SQL 的沙箱禁止外部访问，所以输入必须由引擎先物化，不能在沙箱内读取远程数据。
5. **GC 和维护锁**：当前 GC 只能离线独占执行。Azure 上需要用 Blob lease 实现 `_MAINTENANCE.lock`，并且只能由单独的维护任务执行。

## 3. Azure Functions Runtime

- 触发器（Timer、Event Grid 或 HTTP）把触发事件转换为 `RunRequest`，然后调用同一个 `Project` 核心。
- 临时目录使用实例本地磁盘，DuckDB 的 `temp_directory` 指向这里。`memory_limit` 和 `threads` 按 Function 套餐配置。
- **并发与重试**：同一个项目可能同时运行多个实例，提交冲突（退出码 3）可以由宿主安全重试。sink 是 at-least-once 且幂等的，可以重放。
- **超时**：Consumption 套餐有执行时限。实测（Phase 7）中 100 万 policy 的增量刷新需要 0.97 s、峰值内存 1.4 GiB，这是本地 arm64 的数据，不能直接外推到 Functions。必须在目标套餐上重新测量。
- 凭据使用 Managed Identity（`DefaultAzureCredential`），配置中不写密钥。

## 4. 实施步骤与验收

| 步骤 | 内容 | 验收 |
|---|---|---|
| A1 | 核心：把 `local_path` 依赖抽象为可读源（临时副本或 URL） | 全部现有测试通过；本地行为不变 |
| A2 | `AdlsStorageProvider` 及契约测试套件（复用现有 storage 测试，在 Azurite 模拟器上运行） | 条件写并发测试通过；故障注入测试通过 |
| A3 | ADLS Source/Sink | 增量与全量对拍在 Azurite 上通过 |
| A4 | `AzureFunctionsRuntime` 和部署样板（独立包，不进核心） | 本地 Functions Core Tools 端到端通过 |
| A5 | 在真实 Azure 上运行基准，报告延迟、RU 和存储费用 | **需要用户授权的付费操作**，按 CLAUDE.md 先停下确认 |

## 5. 风险

- 对象存储的 list 是最终一致的：manifest 发现不能依赖 list，必须继续使用递增编号加条件写。
- 网络 IO 会放大 row group 小读取的开销。本地实测中增量路径已经慢于全量，在云上差距可能更大，需要先改进 [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md) §5 中列出的读取路径。
- Functions 的冷启动和导入开销没有计入现有的计时边界。
