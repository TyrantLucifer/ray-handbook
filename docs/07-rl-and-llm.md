# 第 7 章 · Ray 与 LLM / RL

> 目标：理解 Ray 在 LLM 训练与 RL rollout 链路里的实际位置，结合你之前那本《大模型训练与数据供给》。

---

## 1. 为什么 LLM/RL 特别需要 Ray

LLM 后训练（尤其 RL / 刷数）有几个特点：

- **任务粒度细**：一道题一条轨迹就是一个任务，需要成百上千并发
- **资源异构**：CPU（数据处理/沙盒）、GPU（推理/训练）混合
- **动态性**：题目难度不同、轨迹长度不同，任务完成时间差异大
- **需要状态**：agent 环境/沙盒是有状态的
- **需要组合**：rollout → judge → 训练，多个阶段协同

这正是 Ray 的强项：**细粒度动态调度 + 有状态 Actor + CPU/GPU 统一资源管理**。

---

## 2. RL / 刷数链路的 Ray 视角

```
┌──────────────────────────────────────────────────────┐
│ Driver (训练/调度进程)                                 │
│   │                                                   │
│   ├── Rollout Workers (Ray Actors)                    │
│   │     每个 worker: 拉题 → 跑 Harness → 收轨迹        │
│   │     资源: 1 GPU (推理) 或 CPU (沙盒/工具)          │
│   │                                                   │
│   ├── Judge Workers (Ray Actors / Serve)              │
│   │     给轨迹打分 → reward                           │
│   │                                                   │
│   └── Trainer (Ray Train / 自研)                      │
│         用轨迹/优势更新策略                            │
└──────────────────────────────────────────────────────┘
```

### Rollout Worker 是什么

- 一个 **Ray Actor**，常驻持有模型/推理引擎（如 vLLM）
- 接收题目 → 调模型生成 → 通过 Harness 执行工具/沙盒 → 返回轨迹
- 多个 worker 并行跑不同题目，实现 BoN 采样
- 资源声明 `num_gpus=1`（推理）或 `num_cpus`（纯沙盒）

### 为什么用 Actor 而不是 Task

- 模型加载一次常驻，避免每次 task 重新加载（代价极高）
- 有状态（KV cache、会话、沙盒）
- 可以控制并发（`max_concurrency`）

---

## 3. verl：基于 Ray 的 RL 框架

**verl** 是常见的开源 LLM RL 框架（RLHF/RLVR/GRPO），架构上：

- 用 **Ray** 管理 rollout worker 和训练 worker
- **Rollout** 阶段：Ray Actor 跑 vLLM/SGLang 生成轨迹
- **Reward** 阶段：规则/verifier/judge 打分
- **Train** 阶段：FSDP/Megatron 更新策略
- 支持 **hybrid engine**：训练和推理共享/切换资源

> 你如果在内部看到 RL 框架基于 Ray，理解上面那张图就够了。

---

## 4. 结合你的刷数提报

回头看那条提报里的字段，用 Ray 视角解释：

| 提报字段 | Ray 里的对应 |
|---|---|
| 题目 parquet | Ray Data 读入并分发 |
| 目标 Harness 2:1:2 | 调度时按比例分配题目给不同 Harness 的 worker |
| 同题固定同一 Harness | 同一个 key 路由到同一类 worker |
| BoN 8 | 每题 fan-out 8 个 rollout 任务 |
| 沙盒规格 n1-4x/n1-2x | worker/actor 的资源配置 |
| Agentic Judge | 独立 Judge Actor 或 Serve 服务 |
| reward 聚合 | 聚合脚本在 judge 侧或 driver 侧执行 |
| BytedGateWay 鉴权 | driver/worker 统一走网关 |

> 所以"刷数平台"本质上就是：**Ray 集群 + 调度器 + 沙盒/Harness 适配 + Judge 服务 + 数据读写**。

---

## 5. Ray Data 在数据供给流水线里

```
原始题目/轨迹 parquet
  → Ray Data: 格式校验、去重、过滤、tokenize、统计
  → 写出到 HDFS
  → 训练/合板消费
```

Ray Data 适合做：

- 大规模格式转换、过滤、打标
- GPU 批量推理打标（如用 judge 模型批量打分）
- token 统计、长度分布统计

---

## 6. 其他相关场景

| 场景 | 用法 |
|---|---|
| **离线批量推理** | Ray Data + GPU `map_batches` |
| **在线推理/Judge** | Ray Serve + vLLM |
| **SFT 训练** | Ray Train + FSDP/DeepSpeed |
| **超参/配方实验** | Ray Tune |
| **RL rollout** | Ray Actor + 推理引擎（verl 等） |
| **Agent 沙盒** | Ray Actor 管理环境/容器 |

---

## 7. 常见坑

1. **rollout worker 重复加载模型**：用 Actor 常驻，别用 Task
2. **GPU 利用率低**：推理引擎 batching 没开、worker 数不够、数据供给慢
3. **沙盒泄漏**：Actor 异常后环境没清理，要设重启/清理策略
4. **长尾任务**：某些题跑很久拖住整体，需要超时和重试
5. **对象存储爆**：轨迹数据大，及时写外部存储并释放 ObjectRef
6. **Judge 成为瓶颈**：判分服务要独立扩缩，别和 rollout 抢资源

---

## 8. 本章小结

- LLM/RL 需要 Ray 的细粒度调度、Actor 状态、CPU/GPU 统一资源
- 典型架构：Driver + Rollout Actors + Judge + Trainer
- 刷数平台 ≈ Ray 集群 + 调度 + Harness/沙盒 + Judge + 数据读写
- verl 等 RL 框架用 Ray 管 rollout 和训练

下一章：[生产实践与排障](08-production.md)。
