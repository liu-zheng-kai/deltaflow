# Known Limitations（第一版）

## 性能（实测，见 [BENCHMARK_REPORT.md](BENCHMARK_REPORT.md)）

- 在已测的全部 8 个场景（1 万–100 万 policy、0.1%–10% 增量、3/6/12 表、均匀或倾斜）中，增量刷新都**慢于**全量刷新，耗时为全量的 1.21–2.17 倍，峰值内存和推导扫描字节也都更高。是否存在增量更快的规模或影响面，**没有测量**。
- 状态存储在刷新前为源数据的 4.72–7.37 倍，刷新后为 4.78–7.96 倍，索引是主要部分。
- 基准中的增量路径是强制执行的（`max_affected_ratio: 1`）；生产配置的比例回退会在影响面过大时改走全量。
- 小增量也会因为多表关联而放大影响面：每张表 1% 的输入变化影响约 10% 的 policy。分区重算的粒度是 π，热点分区（扇出很大）的重算成本高。
- 扫描字节是根据 Parquet 元数据推导的，不是 OS 实测 IO；row group 裁剪只对有符号 ≤64 位整数键生效。
- 单次运行内会缓存 footer 和 row group，所以增量运行的内存随影响面增大而增加。

## SQL 与语义

- 可增量的 SQL 子集为 C1–C13：
  - 不支持子查询、窗口函数、UNION、RIGHT/FULL JOIN、递归和全局聚合；
  - 派生聚合只能出现在单表叶子节点；
  - 连接列类型必须完全一致，同一连接中重复的连接列不可增量。
  不满足时回退全量（并报告原因），或按配置拒绝执行。
- 读取外部数据的 SQL（表函数）在任何模式下都不执行。
- 只提供批次净变化，不提供日志级 CDC。迟于回看窗口的内容更新只能由 `full_snapshot` 对账修复；完整键集只能发现删除和缺失的键。
- 类型白名单：不支持 HUGEINT/UHUGEINT 列、INTERVAL、UUID、TIMESTAMP_S/_MS 和嵌套类型。结果中的 HUGEINT 以 DECIMAL(38,0) 存储，sink 输出的也是编码后的类型。
- Schema 固定。结果 schema 变化时，变更日志会重置（`changes.reset = true`）。

## 状态与运维

- **压实未实现**（`maintain --compact` 退出码为 5）。每批变化追加一个 delta 段；结果段和变更日志不压实，也不会被 GC。
- GC 只能离线、独占执行；不执行 GC 时存储会持续增长。
- 采用乐观并发和单写者语义，高频并发 ingest 会触发冲突或重试。
- 本地 `put_if_absent` 依赖 `os.link`；在不支持硬链接的文件系统上会报错，不降级。

## 连接器与运行时

- Source 只有本地 CSV/Parquet（`FileSource`），而且以“完整当前内容的 SQL”形式实现，时间窗在 DuckDB 内过滤。设计中的细粒度 Source 接口（`capabilities`、`extract_window`）尚未实现。
- Sink 只有 `parquet_changes` 和 `parquet_snapshot`。扩展 sink 需要在进程内调用 `register_sink`，尚无 entry point 自动发现，YAML 也无法引用未注册的类型。
- Runtime 只有 `LocalRuntime`。`--runtime` 只能选择当前进程内已注册的实现。
- StorageProvider 只有本地文件系统实现。ADLS/S3 只有接口约定（条件写语义），见 [AZURE_ADAPTER_PLAN.md](AZURE_ADAPTER_PLAN.md)。
- 没有 Web UI、调度器或分布式执行（按范围排除）。
- `deltaflow init` 的模板不含数据；可运行的示例数据由 `deltaflow generate` 生成。
