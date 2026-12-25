# 第 9 章 · 术语表

> Ray 相关术语中英对照 + 一句话解释。

---

## Ray Core

| 术语 | 解释 |
|---|---|
| Driver | 提交任务的入口进程（跑你的主程序） |
| Task | `@ray.remote` 装饰的无状态远程函数调用 |
| Actor | `@ray.remote` 装饰的有状态远程对象 |
| ObjectRef | 远程结果的引用句柄 |
| `ray.put` | 把对象放入 object store 并返回 ref |
| `ray.get` | 阻塞获取 ObjectRef 的结果 |
| `ray.wait` | 等待一组 ref 中部分完成 |
| Object Store / Plasma | 节点内共享内存对象存储 |
| GCS（Global Control Store） | 全局元数据与调度控制 |
| raylet | 节点上的调度与资源管理进程 |
| Head Node | 集群主节点（GCS + Dashboard） |
| Worker Node | 执行任务的节点 |
| Placement Group | 预留成组资源的机制 |
| Resource（num_cpus/num_gpus） | 任务/Actor 的逻辑资源声明 |
| Custom Resource | 自定义资源类型（如 accelerator_type） |
| Dynamic Task Graph | 通过 ObjectRef 依赖动态生成的任务图 |
| `max_retries` | Task 失败重试次数 |
| `max_restarts` | Actor 失败重启次数 |
| `max_concurrency` | Actor 并发方法调用数 |
| Dashboard | Ray Web UI |

---

## Ray Data

| 术语 | 解释 |
|---|---|
| Dataset | Ray Data 的核心数据抽象 |
| `read_parquet` / `read_json` | 读取数据 |
| `map_batches` | 按 batch 处理数据（可声明 GPU） |
| `filter` / `flat_map` | 过滤 / 一行变多行 |
| `repartition` | 重分区调整并行度 |
| Streaming Execution | 流式执行，流水线处理 |
| Backpressure | 背压，防止上游压垮下游 |
| Block | 数据分片单位 |
| `batch_format` | map_batches 的输入格式（pandas/numpy/pyarrow） |

---

## Ray Train

| 术语 | 解释 |
|---|---|
| TorchTrainer | PyTorch 训练器 |
| ScalingConfig | 声明 worker 数、GPU、资源 |
| `train_loop_per_worker` | 每个 worker 的训练循环 |
| `prepare_model` | 自动套分布式包装（DDP/FSDP） |
| `get_dataset_shard` | 获取本 worker 的数据分片 |
| Checkpoint | 训练快照，用于恢复/评测 |
| `ray.train.report` | 上报指标和 checkpoint |
| 弹性训练 | 支持 worker 增减/容错 |

---

## Ray Tune

| 术语 | 解释 |
|---|---|
| Search Space | 超参搜索空间 |
| Trial | 一组超参的一次训练 |
| Scheduler | 试验调度器（FIFO/ASHA/PBT） |
| ASHA | 异步连续减半早停算法 |
| PBT | 种群训练 |
| Search Algorithm | 选下一组超参的算法 |
| Tuner | 超参搜索统一入口 |
| `tune.report` | trial 上报指标 |

---

## Ray Serve

| 术语 | 解释 |
|---|---|
| Deployment | 可扩缩的服务单元 |
| Replica | Deployment 实例 |
| Ingress | 入口服务，路由请求 |
| `bind()` | 绑定 deployment 与参数 |
| Autoscaling | 自动扩缩容 |
| `@serve.batch` | 请求批处理 |
| Service Composition | 多 deployment 组合 |
| RayService | KubeRay 的常驻服务 CRD |
| RayJob | KubeRay 的一次性作业 CRD |
| RayCluster | KubeRay 的集群 CRD |

---

## LLM / RL 相关

| 术语 | 解释 |
|---|---|
| Rollout | 用模型采样生成轨迹 |
| Rollout Worker | 执行 rollout 的常驻 worker（常为 Actor） |
| BoN | Best-of-N，每题采样 N 条 |
| Harness | agent 运行框架 |
| Sandbox | 隔离的任务运行环境 |
| Judge | 判分器 |
| Reward | 奖励分 |
| verl | 基于 Ray 的开源 LLM RL 框架 |
| vLLM | 高吞吐 LLM 推理引擎 |
| RLHF / RLVR / GRPO | 强化学习相关算法 |
| FSDP / DeepSpeed | 分布式训练框架 |
| Megatron | 大规模模型训练框架 |
