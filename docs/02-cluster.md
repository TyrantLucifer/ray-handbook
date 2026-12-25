# 第 2 章 · 集群与调度

> 目标：理解 Ray 集群的组成、资源模型、调度机制和部署方式。

---

## 1. 集群架构

```
                ┌──────────────┐
                │  Head Node   │
                │  GCS (全局控制)│
                │  Dashboard   │
                └──────┬───────┘
        ┌──────────────┼──────────────┐
        ▼              ▼              ▼
   ┌─────────┐    ┌─────────┐    ┌─────────┐
   │ Worker  │    │ Worker  │    │ Worker  │
   │ raylet  │    │ raylet  │    │ raylet  │
   │ object  │    │ object  │    │ object  │
   │ store   │    │ store   │    │ store   │
   └─────────┘    └─────────┘    └─────────┘
```

关键组件：

| 组件 | 作用 |
|---|---|
| **GCS（Global Control Store）** | 全局元数据、节点注册、actor 目录、调度决策 |
| **raylet** | 每个节点上的调度器和资源管理进程 |
| **object store（Plasma）** | 节点内共享内存对象存储 |
| **Dashboard** | Web UI，看任务、Actor、资源、日志 |

---

## 2. 资源模型

Ray 的资源是**逻辑资源**：

- **CPU**：`num_cpus`（默认按物理核数）
- **GPU**：`num_gpus`（Ray 只负责分配 GPU 编号，不关心显存）
- **自定义资源**：如 `{"accelerator_type": 1}`，通过 `ray start --resources '{"accelerator_type":1}'` 声明

```python
@ray.remote(num_cpus=2, num_gpus=1, resources={"custom": 1})
def f(): ...
```

调度器按资源声明把任务放到有资源的节点。

---

## 3. 调度流程（简化）

1. Driver 提交 Task/Actor
2. 本地 raylet 先尝试本地调度
3. 资源不够则上报 GCS，由 GCS 找合适节点
4. 节点 raylet 拉起 worker 进程执行
5. 结果写入 object store，返回 ObjectRef

> 调度是**细粒度、动态**的：每个 task/actor 单独调度，不像 Spark 按 stage 调度。

---

## 4. Placement Group：把资源"预留"出来

默认调度是"有资源就跑"，但训练/RL 需要**一组资源同时到位**（比如 8 卡同机、或 driver+worker 固定拓扑）。Placement Group 用来预留资源：

```python
pg = ray.util.placement_group(
    [{"CPU": 1, "GPU": 1}] * 8,
    strategy="PACK",   # PACK 尽量集中；SPREAD 尽量分散
)
ray.get(pg.ready())
```

- `PACK`：尽量把资源放同一节点（训练通信快）
- `SPREAD`：分散到不同节点（容错）
- `STRICT_PACK` / `STRICT_SPREAD`：强制

Ray Train、Ray Serve 底层都会用 placement group 做资源预留。

---

## 5. 启动集群

### 本地

```bash
ray start --head          # 启动 head
ray start --address=<head_ip>:6379   # 其他节点加入
```

### Python API

```python
ray.init(num_cpus=8, num_gpus=1)
```

### KubeRay（生产推荐）

KubeRay 是 Ray 官方的 Kubernetes Operator，用 CRD 管理 Ray 集群：

```yaml
apiVersion: ray.io/v1
kind: RayCluster
metadata:
  name: my-ray-cluster
spec:
  headGroupSpec:
    ...
  workerGroupSpecs:
    - replicas: 4
      ...
```

常见对象：

- **RayCluster**：一套 Ray 集群
- **RayJob**：提交一次性作业，跑完回收
- **RayService**：常驻服务（Ray Serve）

### 自动扩缩容

Ray 支持 autoscaler：根据资源需求自动增减 worker 节点（KubeRay 下通过 K8s 扩缩容）。

---

## 6. 日志与监控

- **Dashboard**：任务、Actor、资源、日志、指标
- **日志**：`ray logs` 或在 Dashboard 看
- **指标**：Prometheus 集成（Grafana 看板）
- **调试**：`ray status` 看集群资源，`ray list tasks/actors` 看任务

```bash
ray status
ray logs <worker_id>
```

---

## 7. 常见问题

| 问题 | 原因 | 处理 |
|---|---|---|
| 任务一直 pending | 资源不够/被占满 | `ray status` 看资源，检查是否有僵尸 Actor |
| 对象 OOM | object store 放太多大对象 | 减少大对象、及时释放、增大 object store |
| GPU 利用率低 | 数据加载慢/调度瓶颈 | 检查 Data pipeline、增加并行度、看 MFU |
| Actor 挂了 | 异常/节点故障 | 设置 max_restarts，日志定位 |
| 集群启动慢 | 镜像拉取/依赖安装 | 预构建镜像、缓存依赖 |

---

## 8. 本章小结

- 集群 = Head（GCS）+ Worker（raylet + object store）
- 资源是逻辑资源（CPU/GPU/自定义），调度细粒度动态
- Placement Group 用于预留成组资源（训练/服务必需）
- 生产用 KubeRay：RayCluster / RayJob / RayService

下一章：[Ray Data](03-ray-data.md)。
