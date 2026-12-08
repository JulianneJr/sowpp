# Pointer‑First Shuffle（指针优先Shuffle）选题完整概述

> 用途：直接复制给AI Agent，让Agent理解完整任务背景、研究问题、创新点、约束、实验方案、论文产出、风险与边界，驱动Agent完成**原型代码、实验运行、图表、论文初稿**。 背景来源：华为Aura多模态引擎项目，对标Daft/Ray‑Data，时间紧张，仅做算子层语义原型，**不修改底层分布式Shuffle内核**。

## 一、项目背景

Aura是面向多模态数据湖的处理引擎，原生具备**全局blob数据指针 + 引用计数ref‑count**能力，用于图片、音频、视频等大尺寸多模态载荷处理。 多模态流水线典型负载：`Map → Shuffle(repartition/groupby) → Filter过滤 → 下游UDF处理blob`。 现有通用数据引擎（Daft、Ray‑Data、Spark、DataFusion）行为：只要多模态blob列参与shuffle，就会完整序列化、网络传输、落盘全部二进制载荷；如果shuffle之后紧跟强过滤（大量记录直接被丢弃），大量马上会被过滤丢弃的大blob会无谓消耗磁盘IO、网络带宽、内存，引发OOM风险。

现有竞品限制：Daft/Ray‑Data等没有原生全局blob指针+refcount基础设施，仅靠上层API无法实现“shuffle只传指针、过滤后再加载真实blob”，需要深度修改引擎内核。

## 二、研究问题 Research Question

> RQ：在`Map‑Shuffle‑Reduce`流水线中，shuffle下游紧跟过滤谓词的多模态负载场景下，借助Aura引擎原生的全局blob指针与引用计数生命周期管理，采用指针优先Shuffle范式，将多模态Payload的物化、解码延迟到shuffle完成并且过滤执行完毕，仅对过滤命中的记录加载真实blob，是否可以降低shuffle IO开销、内存峰值，缓解OOM风险？

### 核心创新（Aura特有，不是所有系统共有问题）

1. **指针优先Shuffle**：shuffle流转的是`(shuffle_key, blob_ptr, metadata元数据)`，**不搬运完整多模态二进制blob**；
2. 下游先执行过滤；过滤通过才调用指针加载真实blob；被过滤丢弃记录直接递减refcount释放资源，永不访问原始blob；
3. 该优化依赖Aura原生指针与ref‑count，竞品Daft/Ray‑Data上层API无法等价实现。

> 注意：**本工作为算子层语义验证原型，不修改Aura底层分布式shuffle网络/落盘内核，完整分布式内核改造留作未来工作。**

## 三、限定与边界（非常重要，约束Agent不要过度开发）

1. **时间紧张，只做单机语义原型，不搞真正跨机器分布式shuffle改造；**
2. 负载范围：仅聚焦 `map‑shuffle‑reduce + shuffle后紧跟filter`，**暂不支持复杂Join、多轮shuffle场景，limitation写明；**
3. 数据集：只用COCO图片数据集，图片作为多模态blob；不引入视频、音频混合负载；
4. 外部基线策略：
   - ✅实测：Aura‑Baseline、Aura‑Pointer‑First原型、**Daft（仅调用公开API，不改源码）**；
   - ❌不实测Ray‑Data，改为论文内定性架构对比，减少工作量；
5. 指标采集：端到端耗时、内存峰值、shuffle落盘中间文件总大小（**作为shuffle流量代理指标，拿不到真实网卡字节，论文必须写明该限制**）。

## 四、实验设计（要求Agent完整实现）

### 数据集

COCO图片，转为parquet，图片存储为二进制blob列； 构造多组过滤选择率：`10% / 30% / 50% / 70%`（强过滤到弱过滤，选择率100%时优化收益应当趋近于0，作为合理性校验）。

### 对比基线

1. **Aura‑Baseline**：原生行为，map输出带上完整blob，shuffle传输完整blob，全部物化之后再执行filter；
2. **Aura‑Ours(Pointer‑First)**：指针优先shuffle原型，shuffle只传指针+元数据，下游先过滤，命中才load blob；
3. **Daft‑Baseline**：仅调用公开Python API，不修改Daft源码；完全等价业务逻辑：读COCO → map生成shuffle_key → repartition(shuffle) → filter；collect触发执行。

### 消融实验（2组）

1. 消融1：关闭延迟物化：强制Ours原型收到指针立刻全部load blob，退化为Baseline，验证收益来自“延迟物化”逻辑；
2. 消融2：敏感性实验：改变单张图片blob尺寸，观测blob大小对优化收益的影响。

### 指标集合

1. 端到端wall‑clock延迟（s）
2. 内存峰值（MB）
3. shuffle中间文件总字节（代理shuffle IO流量）
4. 吞吐量 Throughput = 总完成任务数 / 总时间(s)

### 输出产物要求

1. Python原型脚本；
2. 自动跑全参数实验，输出csv结果表格；
3. 输出绘图：选择率‑延迟曲线、选择率‑shuffle文件大小曲线、内存峰值对比柱状图；

## 五、论文产出（VLDB工业原型短文风格，要求Agent输出完整初稿）

> 英文标题：*Pointer‑First Shuffle: Lazy Payload Materialization Post‑Shuffle Filtering for Multimodal Pipelines* 中文标题：指针优先Shuffle：面向多模态流水线的过滤后载荷延迟物化优化

### 章节大纲

1. **Introduction**：多模态shuffle+过滤业务痛点；现有引擎局限；Aura独有的指针refcount基础设施；本文RQ；主要贡献。

2. Background

   ：

   - Aura引擎、Actor‑Pool、全局blob指针+refcount机制；
   - Daft/Ray‑Data/Spark架构定性对比表格，说明竞品为什么上层API无法实现指针优先shuffle；
   - 多模态shuffle现有相关工作。

3. **Problem Definition**：形式化定义map‑shuffle‑filter负载；优化目标（降低shuffle IO、内存峰值）；约束条件。

4. **System Design**：Pointer‑First Shuffle整体架构；map输出；shuffle指针流转；下游过滤驱动blob加载；refcount资源回收；边界case（指针失效、GC）。附核心伪代码。

5. **Implementation**：明确写明：**本工作是算子层语义原型，没有修改Aura底层分布式shuffle内核**；原型实现要点；Daft基线实现说明。

6. **Experimental Evaluation**：实验环境、数据集；对比基线；主结果；消融实验；敏感性分析；Daft对比结果。

7. Conclusion & Limitations

   > Limitation必须写3点：
   >
   > 1. 算子层语义原型，未修改Aura底层分布式shuffle内核，完整分布式实现为未来工作；
   > 2. 当前原型仅支持map‑shuffle‑filter负载，暂不支持Join、多轮shuffle复杂场景；
   > 3. Daft实验仅调用公开API，shuffle流量采用落盘文件大小作为代理指标，无法获取网卡真实传输字节；Daft无上层API开关实现指针优先shuffle。

8. **References**

### 图表清单

- Figure1：Pointer‑First Shuffle系统架构示意图（Baseline vs Ours数据流对比）
- Figure2：不同过滤选择率下，各方案端到端延迟对比
- Figure3：不同过滤选择率下shuffle中间文件大小对比
- Figure4：内存峰值柱状对比
- Figure5：消融实验结果；blob尺寸敏感性曲线

## 六、Agent执行约束（硬性要求）

1. 优先保证**原型逻辑正确、产出实验csv+图表**，不要去改造Aura底层shuffle内核；
2. Daft仅调用公开API，**禁止修改Daft源码**；
3. 所有实验固定同一硬件环境，每轮实验清空shuffle缓存，排除旧缓存干扰；
4. 论文必须把上面全部Limitation明确写出来，不夸大原型能力；
5. 突出Aura的独有优势：全局数据指针+引用计数生命周期，是实现Pointer‑First Shuffle的前提，竞品缺少这套基础设施；
6. 不做NPU异构、大模型推理；只聚焦图片blob指针、拷贝、过滤逻辑。

## 七、风险提示（给Agent知晓）

本优化收益高度依赖过滤选择率；当过滤选择率接近100%（几乎全部记录保留），收益会趋近于0，实验结果必须体现该现象，不能造假。

