# 第 8.5 章 · Ray 与大数据 / AI 生态

> 目标：理解 Ray 和你熟悉的大数据生态、以及 LLM 生态怎么配合。

---

## 1. 存储：HDFS / S3 / TOS / 对象存储

Ray Data 通过 **fsspec / pyarrow** 读各种存储：

```python
from ray.data import read_parquet

ds = read_parquet("hdfs://namenode/path/*.parquet")
ds = read_parquet("s3://bucket/path/*.parquet")
ds = read_parquet("tos://bucket/path/*.parquet")  # 视环境支持
```

注意：

- **小文件问题**：大量小文件会拖慢读，尽量合并
- **认证**：凭证走环境变量/平台注入，不要写死
- **分区**：按目录分区（如 `date=20261223/`）便于增量读

---

## 2. Arrow / Parquet

- Ray Data 内部大量使用 **Arrow** 做列式内存表示
- `map_batches` 用 `batch_format="pyarrow"` 性能好
- Parquet 是训练数据主流格式（列式、压缩、谓词下推）

| 你熟悉的 | Ray Data |
|---|---|
| Spark DataFrame | Dataset |
| Parquet 分区 | 目录分区 |
| UDF | map_batches 函数 |
| Spark SQL | 无 SQL 引擎（需要 SQL 用 Spark/DuckDB） |

---

## 3. Spark 和 Ray 怎么共存

常见架构：

```
数仓/离线表 (Spark) 
   → 导出 parquet 
   → Ray Data 做 LLM 专项处理（tokenize、GPU 推理打标、去重） 
   → 训练消费
```

或者：

- Spark 做 SQL/聚合/报表
- Ray 做 Python 原生 + GPU 的 LLM 数据处理
- 两者通过 parquet/HDFS 交换数据

> 不要强行二选一。**Spark 擅长 SQL 和数仓，Ray 擅长 Python/GPU/训练编排**。

---

## 4. 和训练框架集成

| 框架 | 关系 |
|---|---|
| **PyTorch** | Ray Train 原生支持，FSDP/DDP |
| **DeepSpeed** | Ray Train 支持 |
| **Megatron** | 大规模预训练常用，Ray 做编排 |
| **HuggingFace Transformers** | Ray Train 有 TransformersTrainer |
| **vLLM / SGLang** | Ray Serve / verl 集成做推理 |
| **XGBoost / LightGBM** | Ray 有官方分布式训练封装 |

---

## 5. 和其他分布式框架对比

| 框架 | 定位 | 和 Ray 的关系 |
|---|---|---|
| **Spark** | 数据流/数仓 | 互补，数据交换 |
| **Flink** | 流处理 | 互补 |
| **Dask** | Python 并行/数据 | 类似定位，Ray 生态更偏 AI/RL |
| **MPI** | HPC 并行 | Ray 更高层，易用性更好 |
| **Celery** | 任务队列 | Ray 支持有状态 Actor、GPU、数据流 |
| **K8s** | 容器编排 | Ray 跑在 K8s 上（KubeRay） |

---

## 6. Ray 在 LLM 全链路的定位

```
数据清洗     Ray Data / Spark
tokenize     Ray Data
训练         Ray Train + FSDP/DeepSpeed/Megatron
超参实验     Ray Tune
RL rollout   Ray + verl
在线推理     Ray Serve + vLLM
Judge 服务   Ray Serve
```

一句话：**Ray 是 LLM 训练与数据供给的"分布式底座"，不是替代 PyTorch/Spark，而是把它们编排起来。**

---

## 7. 本章小结

- Ray Data 通过 Arrow/fsspec 读 HDFS/S3/TOS
- 和 Spark 互补：Spark 做数仓，Ray 做 LLM 专项处理与训练编排
- Ray 集成 PyTorch/DeepSpeed/Megatron/vLLM
- Ray 是底座，不是替代品

下一章：[生产实践与排障](08-production.md)。
