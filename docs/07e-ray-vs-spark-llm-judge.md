# 第 7.8 章 · Ray 落地 LLM Judge vs Spark

> 目标：回答一个很实际的问题——用 Ray 做 LLM Judge，比 Spark 有优势吗？什么时候该用哪个？

---

## 1. 先看 LLM Judge 的负载特征

LLM Judge 不是一个普通的数据处理 UDF，它有几个特点：

| 特征 | 说明 |
|---|---|
| **计算重** | 一次打分可能是几秒到几分钟的模型推理 |
| **GPU/模型** | 可能要本地 GPU 推理（judge 模型、Agentic Judge） |
| **有状态** | 模型要加载一次常驻，推理引擎有 KV cache |
| **动态 batch** | 需要 continuous batching 才能吃满 GPU |
| **多轮/工具** | Agentic Judge 要跑检查、读代码、调工具，甚至起沙盒 |
| **长尾** | 不同样本耗时差异极大 |
| **需要并发** | 大量 IO 等待（模型推理、工具调用、网关请求） |
| **结果要落表** | 打分结果和轨迹关联，后续 join/过滤 |

---

## 2. Spark 做 LLM Judge 的方式与瓶颈

### 常见做法

- `pandas_udf` / `mapInPandas` / `applyInPandas` 里调模型或调 HTTP 推理服务
- 或者 Spark 读数据 → 写队列 → 外部推理服务 → 结果回写
- 或者用 Spark 的 GPU 调度（YARN/K8s）跑 RAPIDS/自定义镜像

### 瓶颈

| 瓶颈 | 说明 |
|---|---|
| **模型生命周期** | Executor 里加载模型，生命周期绑定 executor/stage，利用率低；每个 task 重加载代价高 |
| **GPU 调度弱** | Spark 原生不感知 GPU 细粒度资源，依赖 YARN/K8s 配置；GPU 与 task 的映射不灵活 |
| **没有推理服务能力** | 没有 continuous batching、KV cache 复用、动态 batching、自动扩缩 |
| **Python UDF 开销** | 序列化/反序列化、行/批处理模式限制、异步支持弱 |
| **长尾与重试** | 一个 task 失败重跑整个 partition；speculative execution 会重复调模型（烧钱） |
| **Agentic 场景** | 多轮工具调用、沙盒交互、状态保持——Spark 模型完全不擅长 |
| **细粒度资源异构** | CPU 沙盒 + GPU 推理 + 大内存混合，Spark 调度不灵活 |

---

## 3. Ray 做 LLM Judge 的优势

### 3.1 常驻 Actor + 模型只加载一次

```python
@ray.remote(num_gpus=1)
class JudgeActor:
    def __init__(self, model_path):
        self.engine = load_vllm(model_path)   # 常驻
    def score(self, item):
        return self.engine.judge(item)
```

- Actor 进程常驻，模型加载一次
- 每个 Actor 独立处理请求，可控制并发

### 3.2 原生 GPU 资源调度

- `@ray.remote(num_gpus=1)` / `num_gpus=0.5`（共享 GPU）
- Placement Group 保证成组资源
- 调度器按资源声明精确匹配，CPU/GPU/自定义资源统一

### 3.3 Ray Serve：推理服务化

- 自动扩缩（按请求队列/并发）
- 请求 batching（`@serve.batch`）
- 多 replica 负载均衡
- 集成 vLLM/SGLang（continuous batching、OpenAI 兼容 API）
- 滚动更新、版本管理

### 3.4 Ray Data：批量 Judge

```python
ds = ds.map_batches(
    judge_batch,
    batch_size=16,
    num_gpus=1,
    batch_format="pandas",
)
```

- 流式处理大数据集
- GPU batch 推理
- 和训练数据流水线天然打通

### 3.5 长尾与容错

- Task/Actor 级重试（不是整个 partition 重跑）
- 超时控制、失败隔离
- 可 checkpoint/落盘，部分失败只重跑失败部分
- Actor 常驻避免重复加载

### 3.6 Agentic Judge 更自然

- Judge Actor 内部可以调工具、跑代码、起沙盒
- 有状态、多轮、并发控制
- 和 rollout（也是 Ray Actor）在同一套调度体系里

---

## 4. 但也别神化 Ray：Spark 仍然合适的地方

| 场景 | 更合适 |
|---|---|
| 纯数据预处理/join/聚合/SQL | Spark |
| Judge 结果和原始表做大规模 join、统计分析 | Spark |
| 已有成熟 Spark 数仓/调度/权限体系 | Spark |
| Judge 只是调用**远程 API**，不需要本地 GPU/模型 | Spark UDF + 异步并发（或 Ray） |
| 超大规模批处理、成本敏感、无 GPU | Spark |
| 需要 exactly-once 语义的批处理 | Spark（配合幂等） |

**Spark 的优势**：成熟的 SQL 引擎、数据湖集成、运维体系、成本模型。Judge 的"打分"如果只是简单 API 调用，Spark 完全能扛。

---

## 5. 对比总结表

| 维度 | Spark | Ray |
|---|---|---|
| 定位 | 数据流/数仓 | 通用分布式计算 + AI 运行时 |
| GPU 调度 | 弱/需外部配置 | 原生 `num_gpus`、fractional GPU |
| 模型常驻 | 难（executor 生命周期） | Actor 常驻 |
| 推理服务 | 无 | Ray Serve + vLLM |
| 动态 batching | 无 | 有（Serve batching） |
| 长尾任务 | partition 级重试 | task/actor 级重试 + 超时 |
| Agentic/沙盒 | 不擅长 | 擅长（Actor + 沙盒） |
| SQL/join | 强 | 弱（需外部引擎） |
| 运维成熟度 | 高 | 中高（KubeRay 生态） |
| 适合 Judge 形态 | 远程 API 批处理 | 本地 GPU / Agentic / 服务化 |

---

## 6. 推荐架构：混合

```
数据准备/清洗/join     → Spark（数仓）
        │  parquet
        ▼
批量 Judge / 轨迹判分  → Ray Data + Ray Serve（GPU 推理）
        │  parquet
        ▼
结果关联/统计/报表     → Spark
```

或者：

- Spark 读数据 → 调 Ray Serve 的 HTTP API（Judge 服务）→ 写回结果
- Ray Data 读 parquet → GPU judge → 写 parquet → Spark 做后续分析

**核心原则**：**让 Spark 做它擅长的数据加工，让 Ray 做它擅长的模型推理/有状态任务/调度。**

---

## 7. 什么时候选 Ray 而不是 Spark（决策清单）

满足以下任意两条，优先 Ray：

- [ ] Judge 需要本地 GPU 推理（不是远程 API）
- [ ] 需要模型常驻、continuous batching、高 GPU 利用率
- [ ] Agentic Judge：多轮工具调用、沙盒、代码执行
- [ ] 任务长尾严重，需要细粒度超时/重试/部分重跑
- [ ] 需要在线服务化（同一套逻辑既做离线批量又做在线打分）
- [ ] 资源异构（CPU 沙盒 + GPU 推理混跑）
- [ ] 要和 rollout / 训练编排在同一套调度体系里

满足以下更多，选 Spark：

- [ ] 主要是 SQL/join/聚合
- [ ] Judge 是远程 API 调用，无本地模型
- [ ] 已有成熟 Spark 平台和权限体系
- [ ] 数据量极大且成本敏感

---

## 8. 本章小结

- LLM Judge 负载重、要 GPU、要常驻模型、要动态 batching、要处理长尾和 agentic 交互
- Spark 在数据加工/SQL 强，但 GPU 调度、模型常驻、推理服务、agentic 场景弱
- Ray 在 GPU 调度、Actor 常驻、Serve 推理服务、Ray Data 批量推理、长尾容错上有明显优势
- 最佳实践是**混合**：Spark 做数据，Ray 做推理/判分
- 决策看负载特征，不要为了用 Ray 而用 Ray

下一章：[生态集成](08b-ray-ecosystem.md)。
