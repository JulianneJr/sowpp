弹性 



全局控制，动态，观测到数据流转速度，在不同池子间调度

ray data ，每一步不能弹性，事先定好，*静态*







韧性



echannel账号



stage / pipeline混合执行，物化/流式

stage 类似spark，物化完了，容错大，大规模



| 概念         | 含义                                    | 特点                                       |
| ------------ | --------------------------------------- | ------------------------------------------ |
| **Stage**    | 以 Shuffle / 宽依赖为边界划分的执行阶段 | Stage 之间通常物化中间结果，便于容错和重算 |
| **Pipeline** | Stage 内部算子串联执行                  | 数据在内存中流式传递，减少中间落盘         |
| **物化**     | 中间结果写入磁盘或内存缓存              | 容错好、适合大规模，但延迟更高             |
| **流式**     | 数据边生产边消费                        | 延迟低，但对持续资源和状态管理要求更高     |







Aura论文：

Aura: A Unified Query Engine for Relational, Vector, and AI Workloads

技术点，组件，挑战

去中心化调度，过滤（仅传输所需数据，Aura DN→UDF，选择性）

ray数据一旦打包，不能拆包



![image-20261119111831232](C:\Users\93120\AppData\Roaming\Typora\typora-user-images\image-20261119111831232.png)

![image-20261119111900703](C:\Users\93120\AppData\Roaming\Typora\typora-user-images\image-20261119111900703.png)



老的 头部的 yingwang34，停留在老的支架上

全局数据指针，数据流转，shuffle，指针通过shuffle来流转/shuffle

指针传来传去，reference count，上游不用了，下游需要，引擎内部做



- **Map / 上游任务** 产出 `(key, value)`
- **Shuffle** 把相同 key 的数据发到同一个下游分区
- **Reduce / 下游任务** 再按 key 聚合、排序、join













Spark/Glue/Databricks

OLAP：面向**海量数据多维分析、聚合、多表 Join、报表、Ad-hoc 查询**，读多写少。

ETL：数据处理流程，抽取 转换 加载

Eager API：用一行代码**马上计算、返回结果**。

Lazy：定义算子，但不真正执行；直到遇到行动算子（`collect/show/write`）才生成完整执行计划，一次性优化后执行。







1. **复现 Daft 的 AI Benchmark**
   - 不要一上来就跑 8 节点。先在单机单卡跑通 Daft 的官方脚本（音频、文档、图像、视频），看看那 1465s 或者 2225s 是怎么跑出来的。
   - **关键点**：看看 Daft 怎么定义 Workload，怎么配置 Batch Size，这决定了你给 Aura 写测试脚本的模板。



1. **为了懂 Daft 为什么快**：看 `P0 - Ray OSDI 2018` 和 `Velox PVLDB 2022`（只看 Intro 和架构图，理解 Task、Actor、Morsel 流式执行）。
2. **为了写 Benchmark 报告**：看 `P0 - SemBench PVLDB 2026`（学它怎么定义多模态查询的质量、成本和时间，抄它的实验表格设计）。
3. **为了搞懂 UDF 和调度**：看 `P0 - IMLane PVLDB 2026`（重点看 AI 函数执行、进程级并行，这对应你的 Actor 弹性调度）。
4. ~~**为了把 RL 写进论文**：看 `P1 - BARGAIN SIGMOD 2026`（看它怎么用 LLM 做成本模型，你可以借鉴它写代价预测器）。~~











ray社区详细介绍

daft  ray架构图，有没有链接详细介绍了解

 ai benchmark为什么daft要比别的快那么多，ray data为什么比spark快，核心优势是什么，可以额外列表比较

daft ai benchmark复现难点，所需资源量（运行缺什么，要明确，什么卡，什么配置）

目标Aura，参考的daft的ai benchmark，仅做了解，要做Aura的适配benchmark，优化空间，适配难点，性能差距量化

任务单卡多卡，单任务/全量，Aura的适配benchmark需要测试单任务单节点多卡吗，“工作负载”（Workload）/单个数据任务，还是都测试？



---



















---



## Aura 适配 Benchmark：优化空间与量化差距

### 架构层面的优化空间

Aura 作为参考 Daft 架构的自研系统，适配 Daft AI Benchmark 时，优化空间集中在三个可观测维度：

| 优化维度         | 可操作抓手                                                   | 预期收益方向                             |
| :--------------- | :----------------------------------------------------------- | :--------------------------------------- |
| **流水线重叠**   | 确保下载/解码/推理/写回在算子间流式传递，不做全量物化        | 减少 CPU 空转和 GPU 饥饿，尤其对视频任务 |
| **原生算子覆盖** | 将图像解码、裁剪、编码、视频抽帧做成原生/向量化算子，避免逐行 Python | 图像和视频任务的 CPU 侧吞吐提升          |
| **资源对齐**     | 分区数 × 每分区 morsel 数与 actor 数 × 每 actor 并发对齐；`batch_size` 按显存反推 | 减少尾部任务和 Actor 空转                |



### Aura 当前的已知约束（来自公开文档与 issue）

适配 benchmark 前必须正视这些约束，因为它们直接决定 benchmark 能测出什么、测不出什么：

- **数据加载链路存在“全量加载”倾向**：公开 issue 指出 Aura 框架当前数据加载有“预生成 → 全量落盘 → 顺序消费”的模式，流式数据集支持仍在需求阶段。
- **预处理可能是单机单进程模式**：有 issue 明确提到“当前数据预处理与加载是单机单进程模式，无法发挥 Ray 集群优势”，分布式分片与并行预处理是待补能力。
- Aura 的**不落盘流水线**在智驾场景已有落地，但其调度模型与 Daft 的 morsel + 背压并不完全相同。Aura 更强调 LakeFormation 元数据统一和跨异构资源的“One Pool / One Flow”，而不是像 Daft 那样把查询优化器和微批次执行作为核心卖点。

这意味着：**如果直接拿 Daft 的 8 节点 AI benchmark 套到 Aura 上，很可能瓶颈出现在 Aura 的数据加载/预处理入口，而不是 GPU 推理本身。** 这样测出来的差距反映的是“入口架构差异”，不完全是“推理吞吐差距”。

### 优化空间

基于上述约束，Aura 适配 benchmark 的优化空间主要集中在：

1. **加载与预处理的并行化**：把单机单进程的预处理改为分布式分片，让多个 worker 并行读取和解码，才能让后续 GPU/NPU 推理“有数据可吃”。
2. **流式化数据供给**：从“全量落盘再消费”转向边读边算/流式供给，避免 I/O 和磁盘成为 GPU 的等待点。
3. **CPU 解码与加速器推理的重叠**：Aura 已经宣称流水线并行，benchmark 需要验证的是在实际多模态负载下，CPU 解码是否真的没有阻塞加速器。
4. **分片粒度与 batch 策略**：与 Daft 一样，Aura 的 GPU/NPU throughput 会对 batch size 和分片大小敏感，需要先做小规模调参再进入正式对比。

### 适配难点（明确列出）

| 难点                       | 具体表现                                                   | 对 benchmark 的影响                              |
| :------------------------- | :--------------------------------------------------------- | :----------------------------------------------- |
| **入口单机/串行瓶颈**      | 预处理可能是单机单进程                                     | 多节点扩展性测不出来，差距被入口掩盖             |
| **流式能力不完整**         | 全量加载倾向仍在                                           | 大 workload（如 803K 图片）可能 OOM 或极慢       |
| **与 Daft 的算子语义差异** | Daft 有 embed/classify/prompt 原生函数，Aura 依赖 UDF 注册 | 相同 workload 的“等价实现”需要额外开发           |
| **GPU/NPU 后端差异**       | Aura 智驾场景强调 NPU；Daft benchmark 用 NVIDIA L4         | 不能直接比较绝对耗时，只能比较同硬件下的相对效率 |
| **版本与依赖锁定**         | Aura 的 UDF/算子接口仍在演进                               | 复现脚本需要随 Aura 版本调整                     |



### 性能差距量化方法

不要直接拿 Aura 的总耗时与 Daft 的 1465s（官方四项加总）对比，因为硬件、数据、版本都不同。正确的量化路径是：

1. **建立同硬件基线**：在 Aura 的目标环境（如华为云 8 × 4U16GB1GPU）上，用**同一套数据集、同一模型、同一 batch 配置**分别跑 Aura 和 Daft 参考实现，得到可比的端到端耗时。
2. **逐 stage 拆解**：对每个 workload 记录 **读取耗时、解码耗时、UDF 推理耗时、写回耗时**，定位差距来自哪个 stage。
3. **量化差距归因**：如果 Aura 比 Daft 慢 X%，用 stage 级数据判断是“解码慢”（原生算子不足）、“调度慢”（任务粒度/分区不合理）还是“I/O 慢”（对象存储拉取策略不同）。

**口径 A：单任务单节点多卡，同硬件下的“加速器效率”**
在**同一台 4×L4 或 8×L4 节点**上，分别跑 Daft 单机/Ray Runner 和 Aura，测每个 workload 的**端到端耗时**、**GPU 利用率**、**CPU 解码占用时间占比**。这个口径排除网络和跨节点调度差异，最能暴露 Aura 在**单节点内 CPU-加速器流水线**上的差距。

**口径 B：全量多节点，同规模下的“扩展性”**
如果 Aura 具备多节点能力，按 Daft 的 8×1 节点规格跑全量 workload，测**总耗时**和**每节点吞吐**。如果 Aura 当前只能单机预处理，这个口径的差距会非常大，但需要明确标注“差距主要来自数据入口，而非推理内核”。

**口径 C：只测“推理阶段”的隔离 benchmark**
用相同的一批已解码 tensor/parquet 作为输入，绕过加载和解码，单独测 Aura 和 Daft 在**纯 GPU/NPU 推理调度**上的吞吐。这个口径用于回答“如果入口问题解决，Aura 的推理调度本身有多大差距”。



### 对 Aura 适配 Benchmark 的建议

**建议同时覆盖“工作负载级”和“单任务级”两个粒度，单节点多卡视模型需求决定是否纳入。**

| 测试粒度                                       | 是否建议纳入 | 理由                                                         |
| :--------------------------------------------- | :----------- | :----------------------------------------------------------- |
| **完整工作负载**（如完整跑 803k 图像）         | ✅ **必须**   | 这是与 Daft 官方结果和 SOW 基线对齐的唯一口径；用于端到端验收。 |
| **单任务级**（单个视频对象检测、单张图像分类） | ✅ **建议**   | 用于归因分析：当工作负载级出现差距时，单任务级 profiling 能区分是“单次执行慢”还是“流水线/调度差”。 |
| **单节点多卡（单任务跨 2 卡）**                | ⚠️ **按需**   | 如果 Aura 的目标模型在单卡上装得下且显存充裕，优先测数据并行（多节点单卡）；只有当模型规模必须跨卡时，才纳入多卡模型并行测试。 |

**要测，而且建议作为 Aura 适配 benchmark 的第一优先级。**

原因不是“多卡一定代表真实场景”，而是 Aura 当前的已知瓶颈恰恰在**单节点内的 CPU 预处理与加速器之间的配合**。单任务单节点多卡是隔离这个瓶颈的最小可控实验：

- 它去掉了跨节点网络和分布式调度的干扰；
- 它直接暴露“1 个任务能否把同一节点上的多张卡喂满”；
- 它对 Aura 的“单机单进程预处理”假设最敏感——如果单节点多卡都喂不满，多节点全量 benchmark 的差距基本可以预判。

Ray Data 的公开材料也把多 GPU 扩展性作为标准评估维度：从 1 GPU 到 2/4/8 GPU 测加速比，正是为了区分“单卡效率”和“多卡调度效率”。

### 建议的测试矩阵

| 测试层级                            | 目的                                          | 是否必须                                                     |
| :---------------------------------- | :-------------------------------------------- | :----------------------------------------------------------- |
| **单任务 / 单节点 / 单卡**          | 基线正确性、单卡吞吐、batch 调参              | ✅ 必须                                                       |
| **单任务 / 单节点 / 多卡（2/4/8）** | **Aura 核心适配难点**：CPU 预处理能否喂满多卡 | ✅ **优先必须**                                               |
| **单任务 / 多节点**                 | 跨节点调度与数据分片扩展性                    | 视 Aura 当前分布式能力而定；若当前不支持，标注为“能力缺口”而非“性能差距” |
| **全量多节点、多 workload**         | 对外可比的总吞吐/总耗时                       | 建议在单节点多卡稳定后再做                                   |

**Workload 与单个数据任务的关系**：两者都要，但分阶段。

- **第一阶段**用**单个数据任务**做“微基准”：例如只跑 Image Classification 的一个 shard，或者只跑 Video Object Detection 的 100 个视频。目的是快速迭代和定位瓶颈，成本低。
- **第二阶段**用**完整 Workload**做“对外口径”：对齐 Daft benchmark 的 113,800 音频 / 10,000 PDF / 803,580 图片 / 1,000 视频，这样结果才能和 Daft 的公开数字放在同一张表里。
- **不建议**一开始就上全量多节点：在 Aura 入口瓶颈未定位之前，全量运行很可能只是把单机预处理问题放大，得到“很慢”的结论，但无法定位是加载、解码还是调度的问题。













### 三层架构

**API 层**
分布式数据被抽象为表格，按行切分成多个 Partition 分散到集群节点。默认使用启发式分区策略，也支持手动 repartition。

**Plan 层**
用户 DataFrame/SQL 先转为 `LogicalPlan`，经过逻辑优化器处理：谓词下推、列裁剪、Join 重排序、消除 CrossJoin/Subquery 等；然后转为 `PhysicalPlan`，再做物理层优化（如消除不必要的 repartition）。

**执行层**
Daft 支持两种运行模式：

- **单机 / Native Runner**：使用 **Swordfish** 引擎
- **分布式 / Ray Runner**：使用 **Flotilla** 引擎，由 Ray 负责调度

Swordfish 采用基于微批次（**morsels**）的流式执行模型，数据在 CPU、GPU、网络之间异步流水线流动；Flotilla 把这套流式执行扩展到集群。



### Daft vs Spark vs Ray Data 关键维度对比

| 维度           | **Daft**                                                     | **Ray Data**                                            | **Spark**                                           |
| :------------- | :----------------------------------------------------------- | :------------------------------------------------------ | :-------------------------------------------------- |
| **执行模型**   | 原生流式（morsel 级），算子间不完全物化                      | 流式（block 级），但 query planner 较弱，需大量手动调参 | Stage 同步批处理，stage 间物化落盘                  |
| **算子实现**   | 原生 Rust 算子（解码、裁剪、encode）                         | 部分原生，部分 Python UDF                               | JVM 算子，Python UDF 有跨进程开销                   |
| **GPU 感知**   | 算子级 GPU 资源声明（`@daft.cls(gpus=N)`），Actor 池与数据流紧密耦合 | 支持 GPU，但资源调度与数据流水线耦合较松                | GPU 调度存在但配置复杂（`spark.executor.cores` 等） |
| **分布式调度** | Flotilla（自带 Scheduler/Dispatcher），任务粒度 `SwordfishTask`，支持 SPREAD/亲和性 | Ray Core 调度，用户需理解 Ray 任务模型                  | DAG Scheduler + Task Scheduler，stage barrier 明显  |
| **内存控制**   | 背压 + 动态 Batch，缓冲区有界                                | 流式 block，但 spill 可能过度                           | 依赖 executor memory 配置，OOM 风险高               |
| **多模态原语** | `read_video_frames`、`crop`、`encode_image` 等原生           | 较少原生多模态算子                                      | 基本无原生多模态算子                                |

**Daft 快的三个结构性原因**：

1. **流式执行消除 stage barrier**。Spark 在每个 shuffle 或聚合算子后必须等待全量数据物化；Daft 的 morsel 流在算子间持续流动，CPU 解码、GPU 推理、结果写回可以 pipeline 重叠。
2. **原生 Rust 算子绕过 Python/JVM 开销**。Daft 的图像解码、裁剪、编码等操作在 Rust 层完成，不受 GIL 限制；Spark 的 Python UDF 需要 JVM↔Python 跨进程通信，Ray Data 的部分算子仍依赖 Python 层。
3. **Flotilla 的调度粒度与 GPU 资源对齐**。Daft 的 `ActorUDF` 与 Ray UDFActor 一一对应，Flotilla 的 Scheduler 根据 Worker 资源余量做 SPREAD 调度，避免 GPU 节点被 CPU 任务占满。

**Ray Data 为什么比 Spark 快**：Ray Data 的流式 block 执行避免了 Spark 的 stage 同步物化，吞吐通常提升 2-17 倍；Ray 的 Object Store 基于共享内存，同节点对象零拷贝，而 Spark 的 executor 间数据传输需要序列化。但 Ray Data 的 query planner 不如 Daft 成熟，仍需大量手动分区和 batch 调参。

**边界声明**：上述对比基于官方基准的特定配置（AWS g6.xlarge、轻量模型、均匀数据）。在 CPU:GPU 配比变化、模型变重、或数据长尾分布下，瓶颈可能转移，相对优势会收窄。



### Daft 快的架构原因

**① 原生多模态 + Rust 内核 + 流式 morsel 执行。** Daft 把音频、视频、图像、文档作为一等公民，而不是把二进制塞进字符串列。Swordfish 的 morsel 流式执行让数据在 CPU 解码、GPU 推理、网络 I/O 之间重叠，而不是按 stage 同步等待。官方称流水线执行把 GPU/CPU 平均利用率从 **60% 提升到 80%+**，多模态算子的延迟加载使内存使用减少 15% 以上。

**② 背压（Backpressure）防止 OOM 和 GPU 空转。** 当下游 GPU 推理变慢时，morsel 流水线自动减缓上游加载速度，避免“GPU 等数据”和“内存爆掉”同时发生。在多模态流水线里，OOM 和 GPU 空闲往往是最大的实际性能杀手。

**③ 真正把 GPU 当成调度资源。** Daft 工作节点可以控制分配给它的整机资源，避免 CPU 任务和 GPU 任务在同一节点上互相抢占。这与 Spark 的 stage 同步模型形成本质区别。

### Ray Data 为什么比 Spark 快

Spark 的核心优化目标是 **SQL/表格 ETL**：stage 之间同步执行，中间结果倾向物化，Python UDF 需要跨越 Arrow/序列化边界。在多模态 AI 流水线里，Spark 往往出现“GPU 等待 CPU 解码”的结构性空闲。

Ray Data 的改进在于**流式 block 执行**：算子按 block 流水，不强制落地中间结果，使用 Ray 的细粒度调度和对象存储。因此 Ray Data 比 Spark 更适合异构 AI 流水线。但 Ray Data 仍有两个短板：**容易过度 spill 到磁盘**，以及**缺少成熟的查询优化器**，大量调优负担留给用户。Daft 则同时补上了“流式执行 + 查询优化器 + 原生多模态算子”三个环节。

### 额外列表：三者核心对比

| 维度           | Spark                        | Ray Data                    | Daft（Flotilla/Swordfish）          |
| :------------- | :--------------------------- | :-------------------------- | :---------------------------------- |
| **执行模型**   | Stage 同步，中间结果倾向物化 | Block 流式，不强制落地      | **Morsel 微批次流式 + 背压**        |
| **GPU 利用**   | GPU 常等 CPU 解码，利用率低  | 比 Spark 好，但仍可能 spill | 流水线重叠 CPU/GPU/I/O，利用率 80%+ |
| **多模态原生** | 弱，二进制当作普通列         | 中等，需用户手写逻辑        | **强，音视频/图像/文档一等公民**    |
| **查询优化器** | 成熟（Catalyst）             | 弱，调优负担在用户          | 有 Logical/Physical 两层优化        |
| **OOM 防护**   | 靠静态分区和内存调参         | 有流式，但仍可能过度 spill  | **背压动态控流**                    |
| **生态定位**   | 传统批处理/SQL               | Ray AI 生态内的数据层       | 专为多模态 AI 数据设计              |







**Daft架构**



### 一、整体分层

| 层级                       | 职责                                       | 关键组件/机制                                    |
| :------------------------- | :----------------------------------------- | :----------------------------------------------- |
| **API 层**                 | 用户入口，声明式描述“要做什么”             | Python DataFrame API、SQL 接口                   |
| **Plan 层（规划 + 优化）** | 把用户代码转成可执行的物理计划，并进行优化 | LogicalPlan、Optimizer、PhysicalPlan             |
| **Execution 层**           | 把物理计划拆成任务并真正执行数据           | Swordfish（单机）、Flotilla（分布式）、Scheduler |

------

### 二、三个阶段

#### 1️⃣ Planning（规划）

- 用户的 DataFrame / SQL 操作是**惰性（lazy）**的：只构建执行计划，不读取或转换数据。
- 内部表示为 **LogicalPlan**：一棵运算符树（如 Source、Project、Filter、GroupBy、Join 等）。
- 每个运算符内部包含**表达式树**（列引用、字面量、函数调用、UDF 等）。

#### 2️⃣ Optimization（优化）

Daft 采用**混合优化器**，在触发执行时应用：

- **基于规则的优化**：谓词下推、列裁剪、limit/offset 重写（如 offset+limit 改写为 `global_limit`/`local_limit`）、sort+limit 合并为 `TopN`、子查询展开、冗余 repartition 消除等。
- **基于成本的优化**：Join 重排序，基于源统计信息用暴力枚举选出最便宜的顺序。
- **多模态感知**：Python UDF、模型推理、URL 下载、图像解码等昂贵操作被隔离到独立逻辑节点，不推入扫描阶段，以便独立批处理、调度和背压；并尽可能延迟到 join/聚合之后执行，减少无用计算。

> 火山引擎文档给出了完整的 LogicalPlan → 优化后 LogicalPlan → PhysicalPlan 的示例，直观展示了谓词下推、Limit/Offset 重写、Sort Limit 重写为 TopN 等优化效果。

#### 3️⃣ Execution（执行）

由 `collect()`、`show()`、`to_arrow()`、`write_parquet()` 等物化操作触发。优化完成后的 PhysicalPlan 交给两种 Runner 之一执行：

**① Native Runner（Swordfish，单机）**

- Rust 实现，基于 Tokio 的**流式执行引擎**，多线程并行。
- 把 PhysicalPlan 解析为 **Pipeline 树**，深度优先遍历、依次启动运行。
- 四类 PipelineNode：
  - **SourceNode**（数据源，并发默认上限 8）
  - **IntermediateNode**（Project/Filter/UDF/JoinProbe，并发默认 = CPU 核数）
  - **BlockingSinkNode**（Aggregate/JoinBuild/TopN/Sort，需等全部输入处理完才输出）
  - **StreamingSinkNode**（Limit 等，可提前输出）
- 节点间通过 **Kanal Channel** 传输数据。

**② Ray Runner（Flotilla，分布式）**

- 基于 Ray 构建，每个 Ray Worker 节点运行一个常驻 **RaySwordfishActor**，内部托管一个 Swordfish 实例。
- 核心组件：
  - **Ray Worker Manager**：管理各 Worker 上的 Actor，按需触发 Ray 集群自动扩缩容。
  - **Plan Runner**：把 PhysicalPlan 的 StagePlan 拆成 SwordfishTasks。
  - **Scheduler**：监控任务队列，经 Dispatcher 分发任务，并处理扩缩容请求。
  - **Dispatcher**：按 Worker 节点组织任务，批量提交。
- 每个任务对应 DataFrame 的一个分区，按**数据局部性 + Worker 负载**分配；分区数通常与输入文件数对应。
- 任务输出写入 Ray Object Store，可跨 Worker 移动以支持 groupby、join 等全局操作。
- 节点间 shuffle 通过内置 **Flight Shuffle Server** 实现。

**Flotilla v1.5 与 v1.0 对比：**

- v1.5 用 **Actor 模型 + 单机 Swordfish** 跑 Pipeline 算子，性能显著提升；功能不完整时会回退到 v1.0。
- v1.0 把每个 Stage 拆成多个 **Ray Remote Task** 批量提交，存在两个核心问题：
  - **执行性能低**：任务多时退化为 Stage-by-Stage 执行，多模态异构场景下资源利用不足。
  - **内存压力大**：上下游 Stage 必须全量完成才能推进，中间数据全压在 Object Store，易 OOM。













| 优先级     | 文献                                                         | 对你任务的作用                                               |
| :--------- | :----------------------------------------------------------- | :----------------------------------------------------------- |
| **必读**   | **Daft 官方文档与 Architecture 文档**                        | 先搞清楚 Daft 的 Logical Plan、Runner、UDF、多模态算子和执行路径，比读论文更直接 |
| **必读**   | **Daft AI Benchmark 源码/配置/脚本**                         | 你的核心参考对象。要看 workload 组成、数据规模、指标、baseline、硬件配置、是否含 LLM/Embedding/图像视频 |
| **必读**   | **SemBench: A Benchmark for Semantic Query Processing Engines — PVLDB 2026** | 最直接相关：如何为语义/多模态查询系统设计可比较的质量、成本和性能基准 |
| **必读**   | **Palimpzest — CIDR 2025**                                   | 理解 AI 分析中质量、时间、成本的联合权衡，适合你分析“优化空间”和“性能差距”的维度 |
| **必读**   | **IMLane — PVLDB 2026**                                      | AI UDF/Python 函数执行、进程级并行、CPU-GPU 调度；适配难点很可能在这里 |
| **建议读** | **Velox — PVLDB 2022**                                       | 作为本地向量化执行引擎对照，帮助定位 Aura 与 Daft Native Engine 的性能差距来源 |
| **建议读** | **Ray — OSDI 2018**                                          | 如果 Aura 的适配涉及分布式执行、任务调度、对象存储，则必读；如果只做单机 benchmark，可略读 |

这 7 篇已经能覆盖你任务的四个关键词：**benchmark 设计、AI 算子执行、优化空间、性能差距量化**。

## 按需选读，不要通读

- **如果 Daft benchmark 里有多模态图像/视频/文本处理**：读 **Frequency-Store**、**Samsara**、**ARCADE**，重点看多模态数据布局和语义算子优化。
- **如果 benchmark 涉及 LLM 推理/UDF 成本**：读 **BARGAIN**、**InferF**、**Helium**，重点看重复推理消除、成本模型和缓存复用。
- **如果涉及列式数据到 GPU 的供数**：读 **Youmu**、**Bullion**，重点看 zero-copy 和列式 I/O。
- **如果涉及数据质量约束**：读 **DQDF**，但优先级低。
- **如果涉及分布式 shuffle/容错**：读 **RDD**、**Naiad**，但只在遇到具体问题时读。

## 基本可以不读的

以下论文对“做 Aura 适配 benchmark”不是第一优先级，除非你后续要写系统设计或论文：

- **Modin 2020 / Modin 2022**：DataFrame 系统背景，了解即可，不必精读。
- **Spark SQL**：经典但偏背景。
- **DuckDB Demo**：对照系统，读文档比读 Demo 论文更快。
- **F3、TQP++、FastCompose、One Ring Shuffle、Stratum、Deep Research Runtime、Agent-First Data Systems** 等：属于特定优化方向或下一代系统愿景，和当前“适配 benchmark + 量化差距”距离较远。
- **CAESURA、DRAMA、Templatized Document Collections** 等：除非 Aura 要适配自然语言查询或多模态 planner，否则不必读。



## 执行顺序

1. **先读 Daft benchmark 本身**：列出 workload、算子类型、数据格式、指标、baseline。
2. **再读 Daft Architecture 文档**：画出 Daft 执行链路，标出 Aura 需要替代/适配的模块。
3. **然后读 SemBench + Palimpzest + IMLane**：建立 benchmark 方法论、成本质量权衡、AI UDF 执行的分析框架。
4. **按 benchmark 实际 workload 选读 2～4 篇专题论文**：图像/视频、LLM UDF、分布式、GPU 供数，哪个出现读哪个。
5. **最后做差距量化**：不要只比总吞吐，要拆成 I/O、解码、UDF/推理、shuffle、调度、内存/GPU 利用率、尾延迟和成本。













---





### 如何“接入”动态 Batch 算法与 Actor Pool 弹性调度？

这里的“接入”是指在 Daft 的代码框架中，如何实现和启用这两种能力。

#### 1. 接入动态 Batch 算法

Daft 的动态批处理核心思想是：**Dispatcher 根据 Worker 反馈的执行指标（如延迟、处理速度），动态决定下一个微批（morsel）应该拆分成多大的批次交给算子处理**。

**实现机制（基于 PR #5676 及 Dynamic Batching Blog）**：

- **BatchingStrategy 接口**：每个算子可以关联一个 `BatchingStrategy`。默认是 `StaticBatchingStrategy`（固定大小）。要实现动态调整，需要实现或使用 `LatencyConstrainedBatchingStrategy` 等策略。
- **BatchManager**：负责管理每个算子的批处理状态。它记录 Worker 发来的执行指标（`RuntimeStats`），并据此**重新计算**所需的批次大小（`MorselSizeRequirement`）。
- **Dispatcher**：根据 `BatchManager` 计算出的最新批次大小要求，将上游的微批（morsel）**拆分（split）** 成更小的批次，或**合并（merge）** 成更大的批次，再派发给 Worker 执行。

**面试时的回答要点**：

> “接入动态 Batch 不是简单地调一个 API，而是需要实现一个 `BatchingStrategy`。这个策略需要订阅 Worker 的运行时指标（如 P99 延迟），当发现延迟升高、有 OOM 风险时，自动**缩小** `target batch size`；当资源空闲时，自动**增大** Batch，以提升吞吐。Daft 的 `BatchManager` 和 `Dispatcher` 已经提供了这套动态调整的骨架。”

#### 2. 接入 Actor Pool 弹性调度

Daft 的 Actor Pool 是 Ray 之上的一层封装，用于管理有状态 UDF 的 Worker 池。弹性调度的接入点在于**控制 Actor 的数量**。

**实现机制**：

- **Ray Actor 作为执行单元**：每个加载了模型的 UDF 实例（如一个分类器）被封装为一个 Ray Actor。`ActorPoolProjectOperator` 负责管理这些 Actor 的句柄。
- **Scaling Controller 接口**：Daft 的 ActorPool 内部有一个 `scale` 方法，接收 `ActorPoolScalingRequest` 请求（包含目标 Actor 数量、原因等），来**动态增加或减少**池中的 Actor 数量。
- **与 Ray 的 Autoscaler 协同**：当你通过 Daft 的接口请求增加 Actor 时，Daft 会向 Ray 请求更多资源。Ray 的 Autoscaler 会根据集群资源情况，**触发节点级扩缩容**（如在云上创建新 VM），然后 Daft 在新的节点上启动新的 Actor。

**面试时的回答要点**：

> “Actor Pool 的弹性依赖于两层：**应用层**是 Daft 的 `ActorPoolScalingRequest` 机制，它根据 UDF 的队列长度、处理延迟等指标，决定是否 `scale up` 或 `scale down` Actor 数量；**基础设施层**是 Ray 的 Autoscaler，它负责根据 Daft 提交的资源需求，动态扩缩容物理节点。接入的关键是编写一个**控制器**（比如基于 PPO 的 Agent），它观察 Metrics，然后调用 Daft 的 scaling API，从而驱动整个弹性过程。”



---





**把四个工作负载的 Daft 耗时加总**（音频转录 6m22s + 文档嵌入 1m54s + 图像分类 4m23s + 视频对象检测 11m46s ≈ **24m25s，即 1465s**），或者是在不同硬件/数据子集/引擎配置下记录的某个未公开数字。



**官方四个 AI benchmark 的 Daft 耗时在 2–12 分钟量级，我没有在公开页面看到 2225s 的单项结果，这个数字很可能来自特定环境或汇总口径，我会先确认口径再解读”**



官方 AI Benchmark 在 2025 年 9 月 22 日运行，硬件为 **AWS g6.xlarge × 8 worker**，对比 Daft 0.6.2、Ray Data 2.49.2、Spark 7.10.0。四个工作负载覆盖四种模态和四种典型 AI 操作：

| 工作负载     | 数据规模         | 模型                  | Daft 耗时   | vs Ray Data | vs Spark     |
| :----------- | :--------------- | :-------------------- | :---------- | :---------- | :----------- |
| 音频转录     | 113,800 音频文件 | Whisper-tiny          | **6m 22s**  | 4.6× 慢     | 4.0× 慢      |
| 文档嵌入     | 10,000 PDF       | sentence-transformers | **1m 54s**  | 7.6× 慢     | 4.2× 慢      |
| 图像分类     | 803,580 图像     | ResNet18              | **4m 23s**  | 5.4× 慢     | 10.3× 慢     |
| 视频对象检测 | 1,000 视频       | YOLO11n               | **11m 46s** | 2.2× 慢     | **18.4× 慢** |



这四个负载的设计意图非常明确：**音频转录测 I/O 与变长序列处理**，**文档嵌入测文本密集的 CPU 推理**，**图像分类测高基数小文件的吞吐**，**视频对象检测测解码密集型 + GPU 推理的流水线重叠**。



在于 **数据引擎层对多模态数据的原生处理能力**——把“解码、预处理、推理、写回”收敛到同一个 DataFrame 流水线里，避免了跨系统搬运数据的开销。



COCO 对应图像分类/检测，LibriSpeech 对应音频转录，ActivityNet 对应时序动作定位，Kinetics-400 对应视频行为识别，AVA 对应演员-动作检测。





Daft 与 Ray 的协同：Daft 掌控执行，Ray 提供资源



Daft 有两个 Runner：**Native Runner（Swordfish）** 用于单机，**Ray Runner（Flotilla）** 用于分布式。关键工程优势是 **同一份 DataFrame 业务逻辑，只改 Runner 配置就能从笔记本切到 Ray 集群，业务代码一行不动**。这背后是 **Swordfish 和 Flotilla 的分层**：

- **Swordfish** 是 Daft 的原生流式执行引擎，基于“morsel”（微批次）做流水线内的逐算子流式处理，控制内存和反压。
- **Flotilla** 是 Daft 自己的**分布式调度层**。在 Ray 模式下，Flotilla 负责把逻辑计划拆成任务、管理分区、决定 shuffle/streaming 策略、处理 UDF actor 的生命周期。Ray 负责的是**集群资源分配、任务调度、弹性和动态扩缩容**，但“怎么拆任务、怎么流数据、怎么保持 actor 不饿死也不 OOM”是 Flotilla 的职责。



数据在分布式 worker 之间的传递，早期用 Ray 的 in-memory object store，后来演进为 **Flight Shuffle**（基于 Arrow Flight + 本地磁盘 + 流式读取），以应对多 TB 级 workload 和 object store 的内存压力。UDF 的执行载体是 **RaySwordfishActor**——每个 Ray worker 上对应一个 actor，Flotilla 根据调度策略把任务分发给这些 actor。



协同流程：

1. **用户写 Daft DataFrame**，逻辑与本地完全一致。
2. **`daft.set_runner_ray(address=...)`** 切换 Runner，Daft 将逻辑计划交给 **Flotilla**。
3. **Flotilla 做物理规划**：决定分区数、shuffle 策略、哪些算子可以 pipeline 在一起、UDF 的并发度。
4. **Flotilla 向 Ray 请求资源**，Ray 负责在集群中调度 RaySwordfishActor 和普通 task。
5. **Swordfish 在每个 actor 内部执行流式 morsel 处理**，Flotilla 在全局做任务调度和状态管理。
6. **数据通过 Flight Shuffle 或 Ray object store 在阶段间传递**，Shuffle 时将中间结果写到本地磁盘再流式读取，避免全量 materialize 到内存。



## 端到端多模态任务：一条 DataFrame 收敛全链路

以官方视频对象检测 benchmark 为代表：1,000 个视频 → 解码抽帧 → YOLO11n 推理 → 结构化输出写回。传统做法是“脚本读视频 → OpenCV 抽帧 → 模型推理 → 另写一个脚本落盘”，中间数据散落在文件系统里，scale 时要重写并发和调度逻辑。Daft 的做法是**整条链路收敛到一个 DataFrame 流水线**：

python

```
df = (
    daft.read_video_frames("s3://bucket/videos/*.mp4", image_height=...)
    .into_batches(64)                    # 流式控制 actor 内存
    .with_column("detections", yolo_model(df["frame"]))  # UDF 推理
    .select("video_id", "frame_ts", "detections")
)
df.write_parquet("s3://bucket/output/")
```



`read_video_frames` 支持**读取时下推时间范围/关键帧定位**，避免全量解码不需要的帧。`into_batches` 把大分区切成 morsel 流式喂给下游 UDF，控制每个 actor 的内存峰值。UDF 里的模型加载、batch 管理、并发、重试、反压全部由 Daft 接管，用户只写“对一行数据做什么”。最终写回可以是 Parquet、Lance、Iceberg、Delta Lake 等开放格式，上游索引和下游标注/向量可以分层存储，避免每次迭代重写全量数据。

更复杂的例子是自动驾驶标注流水线：**视频 → CLIP 粗分类 + VLM 结构化打标 → Lance/Parquet 写回**，整条链路在一个 Daft DataFrame 里完成，从单机验证到 Ray 集群扩展不重写业务逻辑。







| 组件          | 所属层级 / 角色               | 核心职责                                                     | 与 Daft 的关系                                               |
| :------------ | :---------------------------- | :----------------------------------------------------------- | :----------------------------------------------------------- |
| **Daft**      | **数据框架 / 用户接口层**     | 提供 DataFrame / SQL API，负责构建逻辑计划（LogicalPlan）并进行查询优化。 | **顶层抽象**，是用户直接交互的对象。                         |
| **Swordfish** | Daft 的**单机执行引擎**       | 基于微批次（morsels）的流式执行，在单节点内实现流水线并行与反压，控制内存。 | **Daft 的执行层组件**。在 Native Runner 模式下直接执行 PhysicalPlan。 |
| **Flotilla**  | Daft 的**分布式调度与执行层** | 将 PhysicalPlan 拆分为跨节点的任务，管理分区、Shuffle 策略、Worker 生命周期，并协调每个节点上的 Swordfish 流式执行。 | **Daft 的执行层组件**。在 Ray Runner 模式下，接管分布式执行逻辑。 |
| **Ray**       | **底层分布式基础设施**        | 负责集群资源分配、任务调度、弹性扩缩容，以及跨节点的对象传输。 | **Flotilla 运行于 Ray 之上**。Flotilla 利用 Ray 获得资源与调度能力。 |
| **Ray Data**  | Ray 生态内的**数据处理库**    | 面向 ML 工作负载（批量推理、预处理）的分布式数据集 API 与执行引擎。 | **Daft 的平行替代品**。二者在功能上重叠（都可做分布式数据处理），但 Daft 使用自己的 Flotilla 引擎，而非 Ray Data 的引擎。 |



- **单机（Native Runner）**：Swordfish 直接消费整个 PhysicalPlan，在单机多核上做流水线执行。
- **分布式（Ray Runner）**：**Flotilla 是“调度大脑”**，它把计划拆开，决定数据怎么在节点间 shuffle。但在**每一个 Ray 节点（Worker）内部**，实际干活的仍然是 **Swordfish**。Flotilla 的“Swordfish-per-node”模型，让每个节点用 Swordfish 流式引擎充分利用本地的 CPU、GPU 和内存。



例如，Flotilla 自己实现 Shuffle 机制（利用 Ray Object Store 或 Arrow Flight），决定 UDF Actor 何时启动、如何避免 OOM，这些都是 Ray 本身不感知的数据逻辑。



**Daft（通过 Flotilla）** 是一个**独立的 DataFrame 框架**，它选择 **Ray 作为其分布式运行时底座**，但**完全使用自己的查询计划器、优化器和 Flotilla 执行引擎**，不依赖 Ray Data 的执行层。



“同一份代码切换 Runner”是如何实现的？

关键在于 Daft 在 **Plan 层**就已经完成了与执行模式无关的抽象。你的 DataFrame 代码先被转化为优化的 **PhysicalPlan**，这个计划本身不关心最终在哪里执行。**执行层**的 Scheduler 根据当前 Runner 配置（`daft.set_runner_ray()` 或默认单机），决定将这个 PhysicalPlan 分派给 **Swordfish（单机）** 还是 **Flotilla（分布式）**。因此，业务逻辑在 Plan 层被“冻结”，切换的只是下方的执行引擎，代码自然无需改动。





Daft 动态批处理的核心洞察非常漂亮：**推理服务器（vLLM/TensorRT-LLM）早就在做 dynamic batching，数据管道面对的是同一类问题——可变计算成本、内存约束、模型相关的 batch 偏好、工作负载漂移，凭什么让数据工程师手动调 `batch_size`？**

实现架构是 **Buffer + BatchManager + 可插拔 BatchingStrategy + 执行统计反馈**：

- 每个算子之间有一个 `RowBasedBuffer`，维护**下界和上界**。调度器根据当前统计调整边界。
- Worker 每完成一个 batch，把 `(batch_size, duration)` 写到共享统计集合。Dispatcher 在下次调度前读取这些统计，交给 BatchingStrategy 计算新的边界。
- 策略是**延迟约束的二分搜索**：如果批次平均耗时超过目标延迟，向下收缩搜索空间；如果远低于目标，向上扩张；接近目标时收紧。下一个 batch size 取搜索空间中点，因此“远离最优时激进探索，靠近最优时保守微调”。
- 算子各自维护独立状态，没有全局协调。但**背压天然耦合**：下游算子想要小批次就少拉数据，上游 buffer 满了自然减速，形成流控。
- 严格需求的算子（比如固定输出 1024 行的 source）不参与动态调整，buffer 负责吸收阻抗不匹配。



面试时可以点出一个**故障模式**：如果数据是长尾分布——90% 小图 50ms、10% 大图 5s——延迟约束二分搜索会在“为了长尾缩小 batch”和“为了短头放大 batch”之间反复震荡，收敛慢。可以进一步说：**在生产中我会监控 batch size 的方差，如果策略震荡说明需要按输入尺寸做分桶或 pre-bucketing，而不是指望一个全局动态策略同时服务所有尺寸。**



Daft 在 Ray 上做 UDF 时，三个参数相互耦合：**partition 数、`batch_size`、`concurrency`**。分区变成 task，task 被分给 RaySwordfishActor，每个 actor 对应一个 worker。ByteDance 团队总结的核心关系是：

```
(concurrency / num_workers) * batch_size = rows_per_task
```

**让每个 actor 在本地始终有足够的 morsel 可处理，既不饿死也不 OOM**。



`into_batches(N)` 用来在分区不均匀或分区过少时重新平衡。

官方 tuning 指南给出了两个可直接落地的公式：

**轻数据（文件路径、metadata）→ `repartition(N)`**：

text

```
Min Rows Per Partition = Batch Size × (Total Concurrency / Nodes)
Max Partitions = Total Rows / Min Rows Per Partition
```



例如 1M 行、4 节点、16 总并发、batch 64 → Min Rows = 256，Max Partitions ≈ 3906，推荐用 ~1000 分区，让每个 task 能跑多个 batch。

**重数据（图像、张量）→ `into_batches(Batch Size)`**：
保持分区足够大（例如 1GB+），用 `into_batches` 在分区内流式切 morsel，避免创建大量微小分区导致调度开销爆炸。

弹性本身由 **Ray autoscaler** 承担。Daft 的 worker manager 会向 Ray 请求资源，Ray 的 reconciliation loop 大约每 5 秒处理一次扩缩容请求。Daft 侧通过 `max_task_backlog` 等参数给 autoscaler “看到需求”的机会，避免集群从零扩时任务已经堆积但 autoscaler 还没被触发。`with_concurrency(N)` 控制 UDF 最大并行度，但**不能超过集群可用资源**——设 `N+1` 而只有 `N` 个可用资源时，第 N+1 个 actor 永远调度不起来，整个 job 会 hang 住。

面试时的高阶理解：**“Actor Pool 弹性调度不是‘设一个 concurrency 让 Ray 自己扩’，而是让‘分区数 × 每分区 morsel 数’与‘actor 数 × 每 actor 并发’对齐。分区太少 → actor 吃不饱；batch 太小 → 调度开销压过计算；concurrency 超过资源 → 调度死锁。弹性是 Ray 给的，但‘弹性发生之前数据切分是否已经合理’是 Daft/Flotilla 层的责任。”**





# 问题

**Prompt 1（架构判断力）：**

> “Daft 在 Ray 上跑分布式时，自己实现了 Flotilla 调度层，而不是直接把执行计划交给 Ray Data。从工程角度看，这个决策在什么 workload 下收益最大、在什么情况下反而是过度设计？如果让你在‘直接用 Ray Data’和‘用 Daft on Ray’之间做选型，你会看哪三个指标？”

**Prompt 2（动态批处理的边界）：**

> “Daft 动态批处理用的是延迟约束二分搜索，在均匀计算成本的数据上收敛很好。但如果视频对象检测的输入分辨率方差极大，90% 的帧很小、10% 的帧 4K，这个策略会出现什么行为？你会怎么从系统侧缓解，而不是让用户回去手动分桶？”

**Prompt 3（Actor 弹性调度的陷阱）：**

> “文档里提到 `with_concurrency(N+1)` 在只有 N 个可用资源时会把 job hang 住。从调度器角度看，这是资源死锁还是超时配置问题？在生产环境中，你会用什么样的可观测指标提前发现‘actor 永远起不来’而不是等它 hang？”

**Prompt 4（端到端流水线的真实瓶颈）：**

> “Daft 视频对象检测 benchmark 比 Spark 快 18 倍。如果让你拆解这个 18×，你会把收益分给‘读取时下推关键帧定位’、‘morsel 流式执行控制内存’、‘UDF 与解码的 pipeline 重叠’、‘Flight Shuffle 减少 object store 压力’各多少？为什么？如果视频全部是 10 秒短片段，哪一项收益会最先消失？”

**Prompt 5（benchmark 解读的批判性）：**

> “官方 AI benchmark 用的是 Whisper-tiny、ResNet18、YOLO11n，而不是完整的大模型。这种‘轻模型 + 大规模数据’的设计，测出来的优势有多少能外推到生产中的 7B/70B 模型推理？在什么条件下 Daft 的优势会被模型本身的 GPU 瓶颈吃掉？”

**Prompt 6（实操落地）：**

> “假设我要在 8 节点 Ray 集群上跑一个 500 万图像的嵌入流水线，每张图解码后约 1MB，模型单卡 batch 64 时吞吐最优。用 Daft 的话，你会怎么设分区数、`into_batches` 大小和 `concurrency`？如果运行中 GPU 利用率只有 40%，你按什么顺序排查——分区、batch、还是 actor 并发？”











**1. 核心补课：分布式数据引擎与执行模型**
*   **执行计划与算子**：理解Aura中SQL/DataFrame如何转化为逻辑计划（Logical Plan）与物理计划（Physical Plan）。
*   **Actor模型与资源池**：Aura底层的Actor Pool是如何管理CPU/NPU异构资源的，以及如何实现细粒度（Actor级）的弹性伸缩。
*   **零拷贝与流水线并行**：理解SOW中提到的“免序列化大对象流转”、“算子融合（Operator Fusion）”以及“不落盘（One Flow）”在系统层面的实现原理。

**2. 核心补课：多模态数据处理特征**
*   **数据格式与解码开销**：了解视频（mp4/av1）、图像（raw/png）的解码过程，以及为何“批大小（Batch Size）”对NPU/CPU的利用率和OOM风险有决定性影响。
*   **UDF（用户自定义函数）代价**：UDF在异构集群上的执行时间波动极大，理解如何通过采集Metrics（如算子类型、资源压力、端到端延迟）来刻画UDF的代价特征。




### 二、 核心概念通俗解释（帮你快速对齐团队语言）

*   **UDF（用户自定义函数）算子**：在多模态数据流中，用户自己写的Python处理逻辑（比如一段调用大模型做图片OCR的代码）。它的特点是黑盒、计算量大、对不同数据的处理耗时波动大。
*   **细粒度自适应资源弹性**：传统的“弹性”是以整个Job为单位增减机器，粒度太粗。细粒度是指能精确到**某个算子（Actor）** 级别，根据实时负载动态增减执行该算子的实例数量，实现毫秒级伸缩。
*   **免序列化大对象流转（Zero-Copy）**：视频帧这种大对象如果在网络或磁盘间来回搬运，序列化和IO开销会吃掉大部分算力。Aura的做法是让数据在内存/Fabric Cache中直接流转，不落OBS盘，从而降低执行时间。
*   **Actor Pool**：Aura中负责承载UDF计算任务的工作进程池，你后续的RL Agent本质上就是在管理这个池子的动态水位。





