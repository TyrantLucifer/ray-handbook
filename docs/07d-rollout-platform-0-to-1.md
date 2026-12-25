# 第 7.7 章 · 刷数平台从 0 到 1

> 目标：用 Ray 从零设计并实现一个"刷数平台"——接收提报、批量 rollout、判分、筛选、落盘、可重跑、可观测。
> 结合你之前那本《大模型训练与数据供给》里的业务概念（Harness、BoN、Judge、reward 阈值）。

---

## 1. 先定义平台边界

**输入**：

- 一条刷数提报（job spec）：题目路径、Domain、Harness 分配比例、BoN、reward 阈值、鉴权方式、特殊环境说明

**输出**：

- 轨迹数据（parquet，含 reward/raw_score/状态）
- 达标轨迹（reward >= 阈值）供 SFT/RL 消费
- 任务状态、统计报告、失败明细

**不做什么**：

- 不负责训练（交给 SFT/RL 训练链路）
- 不负责出题（题目由 Domain 负责人提供）
- 不负责模型服务本身（Judge 可以是外部服务）

---

## 2. 总体架构

```
┌──────────────────────────────────────────────────────────────┐
│ 接入层：提报 API / 表单 / 工单                                │
│   校验 job spec → 生成 job_id → 入库（元数据）                │
└──────────────────────────────────────────────────────────────┘
                          │
                          ▼
┌──────────────────────────────────────────────────────────────┐
│ 编排层：Ray Job (driver)                                      │
│   1. 读题目 parquet（Ray Data）                               │
│   2. 按 Harness 比例分流 + 展开 BoN（每题 N 个样本任务）       │
│   3. 分发到 Rollout Actor 池                                  │
│   4. 收集轨迹 → 送 Judge → 聚合 reward                        │
│   5. 过滤 reward >= 阈值 → 写 parquet（HDFS）                 │
│   6. 更新任务状态/统计/血缘                                   │
└──────────────────────────────────────────────────────────────┘
        │                    │                     │
        ▼                    ▼                     ▼
┌───────────────┐   ┌──────────────────┐   ┌─────────────────┐
│ Rollout Actors│   │ Judge Service    │   │ 沙盒/环境管理    │
│ (Ray Actor)   │   │ (Ray Serve/Actor)│   │ (Actor/容器)     │
│ 模型+Harness  │   │ 规则+Agentic     │   │ 规格/网络/凭证   │
└───────────────┘   └──────────────────┘   └─────────────────┘
        │
        ▼
┌──────────────────────────────────────────────────────────────┐
│ 元数据/存储层：HDFS(题目/轨迹) + DB(任务/血缘/配额) + 审计日志  │
└──────────────────────────────────────────────────────────────┘
```

---

## 3. 核心数据模型

### 3.1 Job Spec（提报）

```json
{
  "job_id": "rollout_20261223_001",
  "domain": "Harness_MoA",
  "owner": "xiaohan",
  "input_path": "hdfs://.../tasks.parquet",
  "harness_mix": {"claude_code": 2, "codex": 1, "moa": 2},
  "fixed_harness_per_task": true,
  "bon": 8,
  "sft_threshold": 0.9,
  "gateway": "byted_gateway",
  "bundle_version": "latest",
  "sandbox_specs": {"n1-4x": 1205, "n1-2x": 61},
  "judge": "judge_aj",
  "aggregation": "custom_aggregation.py",
  "network_policy": "from_bundle",
  "credential_injection": "platform"
}
```

### 3.2 任务单元（Task Unit）

最小调度单元 = `(task_id, harness, sample_idx)`：

```json
{
  "unit_id": "task_001#moa#3",
  "task_id": "task_001",
  "harness": "moa",
  "sample_idx": 3,
  "sandbox_spec": "n1-4x",
  "status": "pending|running|scored|failed"
}
```

**幂等键**就是 `unit_id`：重跑时已成功的不重复跑，失败的可单独重跑。

### 3.3 轨迹结果

```json
{
  "unit_id": "task_001#moa#3",
  "job_id": "...",
  "trajectory": {...},
  "raw_score": 0.85,
  "reward": 0.92,
  "sft_eligible": true,
  "error": null,
  "elapsed_ms": 12345
}
```

---

## 4. 关键设计决策

### 4.1 为什么 Rollout 用 Actor 而不是 Task

- 模型加载一次常驻（加载权重很贵）
- 推理引擎（vLLM/SGLang）需要常驻进程和 KV cache
- 沙盒/环境需要状态和清理
- 用 Actor 池 + 队列分发任务，`max_concurrency` 控制并发

### 4.2 Harness 怎么分流

- **题目粒度固定**：按 `harness_mix` 比例给每道题分配一个 Harness（同题 8 次采样走同一个）
- 实现：读题后按确定性哈希/轮询分配，写入 `task_id → harness` 映射
- 不同 Harness 对应不同 Actor 池（或同一 Actor 内的不同 adapter）

```python
# 确定性分配，保证重跑结果一致
def assign_harness(task_id, mix):
    total = sum(mix.values())
    h = int(hashlib.md5(task_id.encode()).hexdigest(), 16) % total
    acc = 0
    for name, w in mix.items():
        acc += w
        if h < acc:
            return name
```

### 4.3 BoN 怎么展开

- **不要预展开成 8 行存到 parquet**（浪费存储、难管理）
- 运行时 fan-out：每个 task 生成 8 个 unit
- 每个 unit 独立调度、独立重试、独立状态

### 4.4 Judge 怎么解耦

- Rollout 和 Judge 分开：rollout 产出轨迹写队列/表，Judge 消费打分
- Judge 可以用 **Ray Serve**（常驻服务、自动扩缩、batching）或独立 Actor 池
- 好处：Judge 慢不阻塞 rollout；Judge 可以独立扩缩；判分逻辑可单独版本管理

### 4.5 沙盒与凭证

- 每个 unit 按 `sandbox_spec` 申请沙盒（资源规格）
- 网络策略从题包读取
- Web 工具凭证由平台注入（不写进题面/代码）
- 沙盒用完清理，异常要回收（避免泄漏）

### 4.6 失败与重跑

- **unit 级状态**：pending/running/scored/failed
- 失败重试（`max_retries`），仍失败记录原因
- **重跑只跑失败 unit**（幂等键去重），不全量重跑
- 长尾任务设超时，超时记为失败并重试

---

## 5. MVP 代码骨架（Ray Core + Actor 池）

### 5.1 Rollout Actor

```python
import ray

@ray.remote(num_gpus=1)
class RolloutWorker:
    def __init__(self, harness: str, model_path: str):
        self.harness = harness
        self.engine = load_engine(model_path)   # vLLM/SGLang 等

    def rollout(self, unit: dict) -> dict:
        task = load_task(unit["task_id"])
        try:
            traj = run_harness(
                engine=self.engine,
                harness=self.harness,
                task=task,
                sample_idx=unit["sample_idx"],
                sandbox_spec=unit["sandbox_spec"],
            )
            return {"unit_id": unit["unit_id"], "trajectory": traj, "error": None}
        except Exception as e:
            return {"unit_id": unit["unit_id"], "trajectory": None, "error": str(e)}
```

### 5.2 编排 Driver

```python
import ray
from ray.data import read_parquet

ray.init(address="auto")

# 1. 读题
tasks = read_parquet(spec["input_path"]).take_all()   # 小规模可这样；大规模用 Ray Data 流式

# 2. 分流 + 展开 BoN
units = []
for t in tasks:
    harness = assign_harness(t["task_id"], spec["harness_mix"])
    for i in range(spec["bon"]):
        units.append({
            "unit_id": f'{t["task_id"]}#{harness}#{i}',
            "task_id": t["task_id"],
            "harness": harness,
            "sample_idx": i,
            "sandbox_spec": t.get("sandbox_spec", "n1-4x"),
        })

# 3. 按 harness 建 Actor 池
pools = {}
for h, n in spec["harness_mix"].items():
    # 简单起见每个 harness 起固定数量 worker
    pools[h] = [RolloutWorker.remote(h, spec["model_path"]) for _ in range(worker_count[h])]

# 4. 分发任务（简单轮询；生产用队列 + 长尾调度）
import itertools
rr = {h: itertools.cycle(pools[h]) for h in pools}
refs = []
for u in units:
    w = next(rr[u["harness"]])
    refs.append(w.rollout.remote(u))

# 5. 收集 + 判分 + 过滤
from ray import serve
judge = serve.get_deployment("Judge").get_handle()   # 或独立 Actor

scored = []
for r in ray.get(refs):
    if r["error"]:
        save_failed(r)
        continue
    score = ray.get(judge.score.remote(r["trajectory"]))
    r["raw_score"] = score["raw_score"]
    r["reward"] = aggregate_reward(score, spec["aggregation"])
    r["sft_eligible"] = r["reward"] >= spec["sft_threshold"]
    scored.append(r)

# 6. 写 parquet（生产按分片写 HDFS）
write_parquet(scored, spec["output_path"])
```

> 这是**教学版骨架**：生产要换成 Ray Data 流式处理、队列调度、checkpoint、重试、监控。

---

## 6. 生产化要补什么

| 能力 | 做法 |
|---|---|
| **流式处理** | Ray Data `map_batches` + 分片写，不一次性 `take_all` |
| **动态调度** | 用队列/中心调度器分配 unit，避免静态轮询长尾 |
| **超时与重试** | `max_retries` + 超时控制 + 失败落表 |
| **幂等落盘** | 按 `unit_id` 去重，重跑覆盖或跳过已成功 |
| **Judge 服务** | Ray Serve + vLLM，自动扩缩 + batching |
| **沙盒管理** | 独立 Actor/容器池，资源规格、网络、凭证注入、回收 |
| **可观测** | Prometheus 指标（pending/running/failed、tokens/s、GPU 利用率）、日志、Dashboard |
| **元数据/血缘** | DB 记录 job → unit → 轨迹 → 数据集版本 |
| **权限审计** | 走网关鉴权、操作审计 |
| **多租户与配额** | 按 Domain/团队限资源、优先级队列 |
| **灰度与 Canary** | 先小批量验证判分和格式，再全量 |

---

## 7. 从 0 到 1 的分阶段路线

### Phase 0：单机 MVP（1~2 天）

- 本地 `ray.init()`
- 10 道题、1 个 Harness、BoN=2
- 简单规则 Judge
- 结果写本地 parquet

**验证**：链路跑通、unit 状态可查、失败能重试。

### Phase 1：多 Harness + BoN + 判分（3~5 天）

- 多 Actor 池、按比例分流、同题固定 Harness
- BoN fan-out
- Judge 独立 Actor/服务
- reward 聚合 + 阈值过滤
- 失败 unit 重跑

### Phase 2：集群化与稳定性（1~2 周）

- KubeRay 部署 RayCluster/RayJob
- 沙盒规格/网络/凭证注入
- 超时、重试、幂等、部分失败重跑
- Prometheus + 日志 + 告警
- 元数据/血缘入库

### Phase 3：平台化（持续）

- 提报接入与校验（表单/API）
- 配额、优先级、多租户
- 数据版本管理、合板对接
- Badcase 回流闭环
- 成本核算与优化

---

## 8. 常见坑

1. **一次性 `take_all()` 把题目拉回 driver**：数据大时 driver OOM，用 Ray Data 流式
2. **Rollout 用 Task 导致模型重复加载**：必须用 Actor 常驻
3. **静态轮询调度长尾**：某些题跑很久，拖住整体；要队列 + 超时 + 重试
4. **Judge 和 Rollout 抢 GPU**：资源要隔离或 colocate 策略明确
5. **重跑全量**：没有 unit 级幂等，浪费算力
6. **凭证写死**：安全风险，走平台注入
7. **沙盒泄漏**：异常后容器/进程没回收
8. **没有血缘**：出了问题不知道是哪批数据/哪个判分版本
9. **判分过松/过严**：先小批量 canary 校准 reward 分布

---

## 9. 本章小结

- 刷数平台 = 提报接入 + Ray 编排 + Rollout Actor 池 + 沙盒 + Judge + 过滤落盘 + 元数据
- 核心设计：unit 级幂等、Actor 常驻、Harness 分流、BoN fan-out、Judge 解耦、失败重跑
- 路线：单机 MVP → 多 Harness/判分 → 集群稳定性 → 平台化

下一章：[verl 架构详解](07b-verl-architecture.md)。
