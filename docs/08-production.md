# 第 8 章 · 生产实践与排障

> 目标：把 Ray 跑稳、跑快。这一章是实战中最常翻的部分。

---

## 1. 资源与调度排障

### 任务一直 pending

```bash
ray status          # 看集群总资源、已用、剩余
ray list tasks      # 看 pending 的任务
ray list actors     # 看 Actor 占用
```

常见原因：

- 集群资源不够（CPU/GPU 被占满）
- 有僵尸 Actor 占着资源
- 资源声明过大（比如要 8 GPU 但最大节点只有 4）
- Placement Group 等待资源（成组资源凑不齐）

### 排查顺序

1. `ray status` 看有没有空闲资源
2. 看任务/actor 的资源声明是否合理
3. 看是否有 Actor 卡死占资源
4. 看 Placement Group 是否 `STRICT` 导致凑不齐

---

## 2. 内存与 OOM

Ray 里 OOM 有几个来源：

| 来源 | 原因 | 处理 |
|---|---|---|
| **Object store OOM** | 大对象太多，共享内存爆 | 减少大对象、`ray.put` 共享、及时 `del ref`、调大 object store |
| **Worker OOM** | 单任务处理的数据太大 | 调小 batch、分批处理、加内存 |
| **Driver OOM** | 在 driver 里 `to_pandas()` / 收集结果 | 别把全量数据拉回 driver |
| **GPU OOM** | batch 太大/模型太大 | 调小 batch、offload、量化 |

**object store 容量**：默认约节点内存的 30%，可以通过 `ray start --object-store-memory` 调整。

---

## 3. GPU 利用率低怎么办

这是 RL/推理最常见的问题。排查：

1. **数据供给慢**：worker 在等数据 → 检查 Ray Data / 读 HDFS 速度、并行度
2. **batching 没开**：推理时小 batch 浪费 GPU → 开 vLLM/Ray Serve batching
3. **worker 数不够**：并发不足 → 加 worker
4. **长尾任务**：少数任务跑很久 → 超时/重试/拆分
5. **模型重复加载**：用 Actor 常驻
6. **调度开销**：任务太细碎 → 合并 batch

监控指标：GPU 利用率、tokens/s、请求队列长度、MFU。

---

## 4. 日志与调试

```bash
ray logs <worker_id>              # 看某个 worker 日志
ray logs --actor-id <actor_id>    # 看 actor 日志
ray list actors                   # 列 actor
ray dashboard                     # 打开 dashboard
```

- Dashboard 看任务图、资源、日志、指标
- 在代码里 `print` 会进 worker 日志，不在 driver 终端
- 用 `ray.util.state` API 程序化查询任务/actor 状态

---

## 5. 性能调优清单

| 方向 | 做法 |
|---|---|
| **并行度** | 任务数 ≈ 集群核数 × 2~4；Data 用 `repartition` 调 |
| **batch 大小** | 平衡吞吐和内存，map_batches/推理 batching 都调 |
| **资源声明** | 准确声明 CPU/GPU，避免过度申请或调度错位 |
| **对象传递** | 大对象 `ray.put` 共享，避免重复序列化 |
| **避免 shuffle** | 全局排序/groupby 代价高，尽量分区聚合 |
| **Actor 常驻** | 模型/环境加载一次复用 |
| **Placement Group** | 训练/服务预留成组资源，减少调度等待 |
| **checkpoint** | 异步/低频，别阻塞训练 |

---

## 6. 生产部署建议

- **镜像预构建**：依赖提前装好，避免运行时 pip install
- **KubeRay**：用 RayCluster / RayJob / RayService 管理
- **资源隔离**：不同业务用不同集群或 namespace，避免互相抢资源
- **监控告警**：任务 pending 时长、失败率、GPU 利用率、object store 使用率
- **日志集中**：接 ELK/内部日志平台
- **权限与审计**：走统一网关，凭证平台注入
- **失败重跑粒度**：支持按任务/目录/题包重跑，而不是全量重跑

---

## 7. 常见坑速查

| 现象 | 可能原因 |
|---|---|
| 任务 pending | 资源不够 / 僵尸 actor / PG 等资源 |
| OOM | object store 满 / batch 太大 / driver 拉全量 |
| GPU 空闲 | 数据慢 / batching 没开 / worker 不够 |
| 训练慢 | 通信瓶颈 / checkpoint 阻塞 / 数据加载慢 |
| Actor 挂了 | 异常 / 节点故障 / 没设 max_restarts |
| 任务重复执行 | 重试机制导致副作用重复（要幂等） |
| 集群扩缩容慢 | 镜像拉取慢 / 节点启动慢 |

---

## 8. 本章小结

- 排障先看 `ray status`、Dashboard、worker 日志
- OOM 分清 object store / worker / driver / GPU
- GPU 利用率低多半是数据供给或 batching 问题
- 生产靠 KubeRay + 预构建镜像 + 监控告警 + 幂等重试

下一章：[术语表](09-glossary.md)。
