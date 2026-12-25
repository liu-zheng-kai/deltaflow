# DeltaFlow

## 分工与工作边界

你是 Claude Code，独立负责架构、算法、实现、自动化测试、技术文档和修复。Codex 负责初始化、分阶段调度、独立检查代码、运行测试、核验数据和性能、反馈问题及最终验收。你自行选择简单可维护的设计，记录关键取舍。每次只完成 Codex 指定的阶段或修复，报告文件、实际执行的命令及结果、未验证项和风险，然后停止，等待验收通过后再进入下一阶段。Codex 可以代为执行需要终端的验证命令并返回输出。遇到重大架构分歧、权限问题、付费操作或无法保证数据正确性时立即停止并报告。

工作根目录是本项目的当前目录。所有项目文件、虚拟环境、缓存、测试数据、临时文件和输出都放在这里。只使用本项目内容与自行生成的模拟数据。禁止访问公司代码或数据、其他项目、旧会话、外部数据源和用户配置。禁止复制现有项目、修改全局配置、绕过权限审查、部署云资源或向外发布。保留本文件。依赖通过项目本地环境安装，使用常规公开 Python 包。遵守本次会话工具权限。

## 目标与范围

DeltaFlow 是基于 DuckDB 的独立、配置驱动、云平台无关的增量数据计算框架。借鉴 Flink 的框架化设计和使用体验，采用本地批处理，排除分布式流处理架构。目标场景是分钟级 SLA、大存量小增量、十几张表的复杂关联、双向增量 Join、低成本 Serverless。性能目标需要实测。

Python Package First，YAML + SQL Configuration Driven，Cloud Agnostic，Plugin Architecture，Local First，Correctness First。持久化状态与运行环境解耦。保持设计精简。第一阶段产品范围限本地核心引擎、CLI、Python SDK、文件和 Parquet。禁止 Azure Functions 依赖、特定云存储依赖、Web UI、Kafka、Flink、Spark 或其他分布式框架。示例使用模拟保险业务数据，如 Policy、Customer、Coverage、Payment、Product、Address。

## 功能及正确性契约

1. **CDC Generator**。按时间戳提取增量，与历史状态比较，输出 Insert、Update、Delete、Before Image 和 After Image。独立的完整主键对账识别物理删除，明确区分完整键集和局部增量。说明时间戳边界、同时间戳、重复、迟到及冲突输入的语义。明确批次净变化与日志级 CDC 的差异。
2. **Shared State Manager**。维护版本化基础表、CDC Log、Watermark、Snapshot Manifest。多个 Pipeline 可共享基础状态并独立消费各自版本。优先本地 Parquet、不可变版本文件，避免每次更新重写整个数据集。定义一致的版本读取、发布、失败恢复、重试、并发和保留策略。明确结果与消费进度的提交边界，防止跳过或重复应用变更。
3. **Dependency Graph**。从业务 SQL 和显式配置构建关联图，支持多层主外键、一对多、多对一、自关联、同表不同别名。定义第一版可验证的 SQL 子集，检查配置与 SQL 一致性。
4. **Impact Resolver**。任意表变更均须定位受影响的最终业务主键。结合批次前后两个一致状态，覆盖物理删除、外键迁移、关系链变化、多表同时变化、LEFT JOIN 从无匹配到有匹配及反向变化。明确如何处理旧结果消失、新结果出现及多版本追赶。
5. **Incremental Join Engine**。复用原有全量业务 SQL，自动生成安全的增量计划，只重算受影响的业务记录，保留聚合所需的完整输入。解释正确性条件。对无法证明改写安全的 SQL 拒绝增量执行或回退全量，明确报告原因。避免静默产生错误结果。
6. **Relationship Index**。共享反向关联索引，优化主键定位、文件裁剪和关联查询。索引须与快照一致。用实际扫描数据验证小增量路径，说明全量扫描发生的条件。
7. **Result Diff**。比较新旧结果，产生 Insert、Update、Delete、No Change。定义结果键、重复键、NULL 及类型语义。保证幂等、可重试和结果一致。
8. **Connector SPI**。定义可扩展 Source、Sink、Storage Provider，先实现本地文件和 Parquet。预留 ADLS、S3、Oracle、Cosmos DB 等扩展。
9. **Runtime SPI**。本地 CLI 和 Python SDK 调用统一核心，运行环境与计算算法解耦。未来可接入 Azure Functions、Docker、Kubernetes。

## 安装与 CLI

提供可独立安装的 Python 包和可运行的示例 Pipeline。实现以下命令，文档说明参数、输入输出、错误行为及完整使用流程。

- deltaflow init
- deltaflow validate
- deltaflow plan
- deltaflow explain
- deltaflow run --mode full
- deltaflow run --mode incremental
- deltaflow inspect
- deltaflow benchmark

## 验收标准

同一输入数据版本下，Incremental Refresh 的完整结果必须与 Full Refresh 完全一致。用独立全量 SQL 作为参照，逐轮核对表结构、键、行值和重复行，涵盖 NULL 和删行。验证结果变更记录及重放。使用可复现随机种子、多轮增删改和确定性边界案例。覆盖任意关联表变更、外键变化、多层关联、自关联、多表同时变化、重复增量、批次失败恢复、LEFT JOIN 匹配变化、一对多聚合、多 Pipeline 共享状态与不同消费进度、不支持的 SQL 安全回退或拒绝。以实际文件和进程结果为准。

Benchmark 使用模拟数据，改变存量规模、增量比例、关联表数量及数据倾斜程度。比较 Full Refresh Duration、Incremental Refresh Duration、Peak Memory、Scanned Bytes、Temporary Disk Usage、Storage Overhead、Affected Key Count。报告环境、版本、数据参数、重复次数、测量边界、复现命令及正确性检查。区分实测、估算和缺失指标。禁止伪造数据或把未验证目标写成成果。

## 开发阶段与交付

1. 架构设计、模块接口和正确性设计。提交 Architecture Design，包含数据流、契约、算法、边界条件、失败恢复、SQL 支持范围与验证计划。
2. 项目骨架、可安装包、CLI、YAML 和 SQL 配置解析及相应测试。
3. CDC Generator 与 State Manager，含持久化、共享消费、故障与重试测试。
4. Dependency Graph、Impact Resolver 与 Relationship Index，验证旧新状态和关联变化。
5. Incremental Join、Result Diff、完整运行链路及安全回退。
6. 自动化测试和多轮随机数据一致性测试，补齐所有验收场景。
7. 性能 Benchmark、实测报告和文档，完成安装及示例验证。

每阶段均由 Codex 独立审查实际文件、执行测试并反馈，Claude 修复后由 Codex 复验。最终交付完整源代码、本 CLAUDE.md、README.md、Architecture Design、CLI Usage、Example Pipeline、Automated Tests、Benchmark Report、Known Limitations、下一阶段 Azure Adapter 集成计划。以项目内文件为交付形式。
