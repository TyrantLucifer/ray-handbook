# 第 3 章 · Ray Data

> 目标：理解 Ray Data 的编程模型、流式执行机制，以及它和 Spark 的区别。这一章和你大数据背景最贴近。

---

## 1. Ray Data 是什么

Ray Data 是建立在 Ray Core 之上的**分布式数据处理库**，核心抽象是 **Dataset**（类似 Spark DataFrame/RDD，但更偏 Python 原生和流式）。

```python
import ray
from ray.data import read_parquet

ds = read_parquet("hdfs://.../data.parquet")
ds = ds.filter(lambda row: row["score"] > 0.9)
ds = ds.map_batches(tokenize, batch_size=100)
ds.write_parquet("hdfs://.../out")
```

---

## 2. 核心 API

| API | 作用 | 类比 Spark |
|---|---|---|
| `read_parquet` / `read_json` / `read_csv` | 读数据 | `spark.read` |
| `map` | 逐行处理 | `map` |
| `map_batches` | 按 batch 处理（可调 batch_size、GPU） | `mapPartitions` / UDF |
| `filter` | 过滤 | `filter` |
| `flat_map` | 一行变多行 | `flatMap` |
| `repartition` | 重分区 | `repartition` |
| `groupby` / `aggregate` | 分组聚合 | `groupBy` |
| `write_parquet` | 写数据 | `write` |

### map_batches（最常用）

```python
ds = ds.map_batches(
    tokenize_fn,
    batch_size=64,
    num_cpus=1,
    num_gpus=0,
    batch_format="pandas",   # 或 "numpy" / "pyarrow"
)
```

- `batch_format` 决定函数收到什么格式（pandas / numpy / pyarrow）
- 可以声明 `num_gpus`，让 batch 在 GPU 上跑（比如推理/embedding）
- 函数要能处理 **batch**，不是单行

---

## 3. 流式执行（Streaming Execution）

Ray Data 默认是**流式（streaming）**的，不是一次性把整个数据集读进内存：

- 数据按 block/partition 分片，在 worker 间流水线处理
- 算子之间有 **backpressure**，避免上游把下游打爆
- 适合超大数据集和 GPU 推理场景

> 这和你熟悉的 Spark 宽依赖/barrier 不同：Ray Data 尽量流水线化，减少全量 shuffle。

**注意**：某些操作（如全局排序、某些 groupby）会引入 shuffle/barrier，代价高，尽量少用。

---

## 4. 和 Spark 的对比

| 维度 | Spark | Ray Data |
|---|---|---|
| 语言 | Scala/JVM + PySpark | Python 原生 |
| 调度 | Stage/Task 静态 DAG | 动态、细粒度 |
| 执行 | 批处理为主 | 流式、流水线 |
| GPU 支持 | 弱 | 原生支持（`num_gpus`） |
| 生态 | SQL/数仓非常成熟 | 和训练/推理/RL 打通 |
| 容错 | lineage 重算 | 任务重试 + 可 checkpoint |
| 适合 | 大规模 SQL、数仓 | LLM 数据清洗、预处理、推理 |

**实际选型**：

- 纯 SQL/报表/离线数仓 → Spark
- LLM 数据清洗（去重、去污、tokenize、推理打标）→ Ray Data 或 Spark 都可能
- 需要 GPU 推理打标/embedding → Ray Data 更自然

---

## 5. 典型 LLM 数据清洗流水线

```python
import ray
from ray.data import read_parquet

ds = read_parquet("hdfs://.../raw/*.parquet")

# 1. 质量过滤
ds = ds.filter(lambda r: r["length"] > 100 and r["quality_score"] > 0.5)

# 2. 去重（示例：哈希去重需结合全局状态/外部存储）
# 3. 去污（n-gram 重叠检查）
ds = ds.map_batches(remove_contaminated, batch_size=256, batch_format="pyarrow")

# 4. tokenize
ds = ds.map_batches(tokenize_batch, batch_size=1024, batch_format="pyarrow")

# 5. 写出
ds.write_parquet("hdfs://.../cleaned/")
```

> 去重/去污这类需要**全局视图**的操作，通常要配合外部索引（如 MinHash LSH 索引、Bloom filter）或两阶段处理。

---

## 6. 常见坑

1. **大对象/大 batch 导致 OOM**：调小 `batch_size`，控制单 worker 内存
2. **在 driver 里 `to_pandas()` 全量拉取**：会把数据拉回 driver，爆内存；应尽量分布式处理
3. **map_batches 函数里有全局状态**：多 worker 各自一份，语义要清楚
4. **shuffle 太重**：全局排序/groupby 代价高，尽量用分区聚合
5. **并行度不够**：`ds.repartition()` / 设置 `parallelism` 让任务数匹配集群
6. **CPU/GPU 资源声明不对**：`num_gpus` 没写会调度到 CPU，或者过度申请浪费

---

## 7. 本章小结

- Ray Data = Python 原生、流式、支持 GPU 的分布式数据处理
- 核心是 Dataset + map_batches
- 和 Spark 互补：Spark 做数仓/SQL，Ray Data 做 LLM 数据处理与 GPU 推理
- 注意大对象、shuffle、并行度和资源声明

下一章：[Ray Train](04-ray-train.md)。
