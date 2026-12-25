# Ray 扫盲与实战指南

> **一句话主线**：Ray 是一个**通用的分布式计算框架**，把 Python 函数和类变成能在集群上并行执行的任务/服务。它之上长出了数据、训练、调参、服务、强化学习一整套生态。

---

## 这本书写给谁

你是**开发出身、在大数据领域有丰富经验**的工程师，现在做**模型训练相关的数据供给和平台开发**。

你已有的优势：

- 熟悉分布式计算、调度、存储、监控——**Ray 的底层逻辑和你熟悉的东西高度重合**
- 能看懂系统架构，不会被"分布式框架"吓住

你需要补的：

- Ray 的核心抽象（Task / Actor / ObjectRef）和它和 Spark/Flink 的区别
- Ray 各子框架（Data / Train / Tune / Serve / RLlib）分别解决什么问题
- Ray 在 LLM 训练/RL 链路里怎么被用起来

---

## 这本书不是什么

- 不是 API 手册——需要查参数时看官方文档
- 不是源码解析——不逐行讲 Ray 实现
- 不绑定某个版本——概念是稳定的，API 细节以官方文档为准

---

## 三条阅读路线

| 路线 | 适合场景 | 顺序 |
|---|---|---|
| **速通上手** | 马上要写/改 Ray 任务 | [全景地图](00-overview.md) → [Ray Core 基础](01-ray-core.md) → [Ray Data](03-ray-data.md) → [术语表](09-glossary.md) |
| **平台/运维** | 要部署、调优、排障 | [全景地图](00-overview.md) → [Ray Core](01-ray-core.md) → [集群与调度](02-cluster.md) → [生产实践与排障](08-production.md) |
| **LLM/RL 方向** | 做训练数据与 RL rollout | [全景地图](00-overview.md) → [Ray Core](01-ray-core.md) → [Ray Train](04-ray-train.md) → [Ray 与 LLM/RL](07-rl-and-llm.md) |

---

## 全书地图

```
第 0 章  Ray 全景地图        —— 为什么需要 Ray，生态全貌
第 1 章  Ray Core 基础        —— Task / Actor / ObjectRef / 对象存储
第 2.5 章 Ray Core 进阶       —— 序列化、对象溢出、runtime_env、作业提交
第 2.6 章 源码级调度流程      —— CoreWorker → raylet → GCS → worker
第 2 章  集群与调度           —— Head/Worker、GCS、raylet、Placement Group
第 3 章  Ray Data            —— 分布式数据处理，和 Spark 对比
第 3.5 章 Ray Data 清洗实战   —— 完整清洗流水线代码
第 4 章  Ray Train           —— 分布式训练，和 torchrun/FSDP 对比
第 5 章  Ray Tune            —— 超参搜索
第 6 章  Ray Serve           —— 在线推理与 Judge 服务
第 6.5 章 KubeRay 部署实战    —— RayCluster / RayJob / RayService
第 7 章  Ray 与 LLM/RL       —— rollout、刷数提报的 Ray 视角
第 7.5 章 verl 架构详解       —— Worker Group、Hybrid Engine、GRPO
第 7.6 章 RLlib 与传统 RL     —— 通用 RL 框架与 LLM RL 的区别
第 7.7 章 刷数平台从 0 到 1   —— 提报、Actor 池、Judge、落盘、分阶段路线
第 7.8 章 Ray vs Spark 做 LLM Judge —— 负载特征、瓶颈、混合架构
第 8.5 章 生态集成            —— HDFS/Arrow/Spark/vLLM
第 8 章  生产实践与排障       —— OOM、调度慢、GPU 利用率、常见坑
第 11 章 常见问答与自测       —— Q&A 与自测题
第 9 章  术语表
第 10 章 学习路径与资源
```

---

## 一个心智模型

如果你熟悉 Spark：

| Spark 世界 | Ray 世界 |
|---|---|
| RDD / DataFrame | Dataset（Ray Data） |
| Driver + Executor | Driver + Worker（Task/Actor） |
| 窄/宽依赖、DAG | 动态任务图（ObjectRef 依赖） |
| 静态 DAG 调度 | 动态、细粒度调度 |
| 批处理为主 | 批处理 + 在线服务 + 训练 + RL 统一 |
| JVM | Python 原生 |
| 面向数据 | 面向任意 Python 计算（含 GPU） |

**关键差异**：Spark 是"数据流 DAG"引擎，Ray 是"通用分布式 Python 运行时"——它不假设你算的是数据，你可以跑训练、跑推理、跑环境交互、跑在线服务。

---

## 接下来

从 [Ray 全景地图](00-overview.md) 开始。
