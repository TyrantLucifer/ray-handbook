# 第 2.6 章 · Ray 源码级调度流程

> 目标：从源码视角理解一次 `task.remote()` 到任务在某个节点上执行，中间经过了哪些组件、哪些协议。
> 说明：以 Ray 2.x 为例，具体文件路径和函数名会随版本略有变化，但主干流程稳定。

---

## 1. 先认识几个核心进程/组件

| 组件 | 位置 | 职责 |
|---|---|---|
| **Driver** | 你跑的主程序 | 提交任务、持有 ObjectRef |
| **CoreWorker** | 每个 worker 进程内（C++） | 任务提交、对象管理、依赖解析、owner 逻辑 |
| **raylet** | 每个节点一个（C++ 进程） | 本地调度、worker 池管理、资源管理、object manager |
| **GCS（gcs_server）** | head 节点 | 全局元数据、节点/actor/placement group 表、全局调度 |
| **Plasma（object store）** | 每个节点 | 共享内存对象存储 |
| **Object Manager** | 每个节点（raylet 内） | 跨节点对象传输（pull） |
| **Worker Pool** | 每个 raylet | 管理 Python worker 进程的创建与复用 |

关键源码文件（Ray 2.x 参考）：

```
python/ray/remote_function.py            # @ray.remote 包装，.remote() 入口
python/ray/_raylet.pyx                   # Cython 绑定到 CoreWorker
src/ray/core_worker/core_worker.cc       # SubmitTask / Get / 对象管理
src/ray/core_worker/task_manager.cc      # 任务状态、依赖解析
src/ray/raylet/raylet.cc                 # raylet 主进程
src/ray/raylet/scheduling/cluster_task_manager.cc   # 本地调度队列
src/ray/raylet/scheduling/cluster_resource_scheduler.cc
src/ray/gcs/gcs_server/gcs_scheduler.cc  # 全局调度
src/ray/gcs/gcs_server/gcs_actor_manager.cc
src/ray/gcs/gcs_server/gcs_placement_group_manager.cc
src/ray/raylet/node_manager.cc           # worker 池、任务执行
src/ray/raylet/worker_pool.cc
src/ray/object_manager/object_manager.cc
```

---

## 2. 一次 Task 提交的完整链路

以这段代码为例：

```python
@ray.remote(num_cpus=2, num_gpus=1)
def train_step(x):
    return model(x)

ref = train_step.remote(data)
```

### Step 0：Python 侧包装

`@ray.remote` 返回一个 `RemoteFunction`，调用 `.remote()` 最终进入 `_raylet.pyx` 的 Cython 绑定，调用到 C++ `CoreWorker::SubmitTask`。

### Step 1：CoreWorker 构造 TaskSpec

CoreWorker 做的事：

1. **序列化参数**：普通对象用 cloudpickle；大对象（numpy/arrow/tensor）走零拷贝。
2. **解析依赖**：如果参数里有 `ObjectRef`，需要先解析它的位置。
3. **生成 TaskSpec**：包含函数描述符、参数、资源需求（`num_cpus=2, num_gpus=1`）、调度策略等。
4. **本地/远程对象区分**：参数对象如果不在本地，需要等/拉取。

### Step 2：依赖解析（如果有 ObjectRef 参数）

`task_manager.cc` 维护任务状态：

```
WAITING_FOR_ARGS → READY → RUNNING → FINISHED
```

- 有未就绪的 ObjectRef 参数 → 任务处于 waiting
- CoreWorker 通过 owner 查询对象位置，从 object store 拉取（本地直接读共享内存，远程通过 object manager 拉）
- 所有参数就绪 → 任务变成 ready

> 这就是"动态任务图"的底层：依赖不是提前编排的 DAG，而是运行时按 ObjectRef 就绪情况推进。

### Step 3：向本地 raylet 申请 worker lease

CoreWorker 调用 `RequestWorkerLease`（lease 协议）把 TaskSpec 交给**本地 raylet**。

为什么先找本地 raylet？因为本地调度开销小、数据本地性好。

### Step 4：raylet 本地调度（ClusterTaskManager）

本地 raylet 的 `ClusterTaskManager` 尝试本地调度：

1. 检查本地资源是否满足（`num_cpus=2, num_gpus=1`）
2. 满足 → 从 WorkerPool 取/起一个 worker，分配任务
3. 不满足 → 把 lease 请求转发给 **GCS 调度器**（全局调度）

> 不同版本/配置下本地优先与全局调度的比例可能不同（有 hybrid/local/distributed 模式的历史演进），但"raylet 本地尝试 + GCS 全局兜底"是主干逻辑。

### Step 5：GCS 全局调度

GCS 的 `ClusterResourceScheduler` 维护全集群资源视图（每个节点的可用 CPU/GPU/自定义资源）：

1. 遍历/筛选有足够资源的节点
2. 考虑** locality（数据本地性）**：任务参数对象在哪个节点
3. 选择节点 → 向该节点 raylet 发送 `GrantWorkerLease`
4. 如果暂时没有节点满足 → 任务进入等待队列，等资源释放或新节点加入

### Step 6：目标 raylet 拉起 worker 执行

目标节点的 raylet：

1. 从 **WorkerPool** 找空闲 worker，没有就 fork 一个新的 Python worker 进程（`default_worker.py`）
2. 把 TaskSpec 下发给 worker 的 CoreWorker
3. worker 反序列化参数、执行函数
4. 返回值写入本地 Plasma object store
5. 更新对象目录（GCS）：`object_id → 所在节点`
6. 通知 owner（提交该任务的 worker）对象已就绪

### Step 7：结果返回与引用计数

- Driver 的 CoreWorker 收到对象就绪通知，`ray.get(ref)` 返回
- **Owner 机制**：创建 ObjectRef 的 worker 是 owner，负责引用计数；owner 挂了对象会丢失（Ray 的容错边界）
- 下游任务需要该对象时，通过 object manager 从持有节点拉取

---

## 3. 时序图

```
Driver/CoreWorker          Local raylet            GCS scheduler         Target raylet        Worker
      │                        │                       │                     │                  │
      │ SubmitTask(TaskSpec)   │                       │                     │                  │
      ├───────────────────────>│                       │                     │                  │
      │                        │ 本地资源够?            │                     │                  │
      │                        │──是──> 起 worker      │                     │                  │
      │                        │──否──> RequestLease   │                     │                  │
      │                        ├──────────────────────>│                     │                  │
      │                        │                       │ 选节点(资源+locality)│                  │
      │                        │                       ├────────────────────>│                  │
      │                        │                       │  GrantWorkerLease   │                  │
      │                        │                       │                     │ 从 WorkerPool 取/起 worker
      │                        │                       │                     ├─────────────────>│
      │                        │                       │                     │  执行 TaskSpec    │
      │                        │                       │                     │<─────────────────┤
      │                        │                       │                     │ 写 Plasma + 更新目录
      │<───────────────────────┴───────────────────────┴─────────────────────┴──────────────────┤
      │ ray.get(ref) 返回                                                                        │
```

---

## 4. Actor 的调度有什么不同

Actor 是**有状态常驻**的，调度路径不同：

1. Actor 创建任务（actor creation task）像普通 task 一样被调度到某个节点
2. 节点 raylet 起一个常驻 worker 进程，Actor 生命周期内一直存在
3. 后续方法调用（`actor.method.remote()`）：
   - 请求发给**Actor 所在节点**的 raylet（actor 位置固定）
   - 由该节点的 CoreWorker 串行/并发执行（受 `max_concurrency` 控制）
   - 不需要每次重新调度到别的节点

**Actor 调度策略**：

- 默认尽量放在有空闲资源的节点
- 可以用 `scheduling_strategy` 指定节点亲和、placement group
- Actor 挂了默认不重启（`max_restarts` 可配），GCS 的 `GcsActorManager` 负责生命周期

---

## 5. Placement Group 调度

`gcs_placement_group_manager.cc` 负责：

1. 把 placement group 的 bundle 请求（如 8 个 `{CPU:1, GPU:1}`）当成原子资源需求
2. 在集群里找满足策略的节点组合：
   - `PACK`：尽量集中到少数节点
   - `SPREAD`：尽量分散
   - `STRICT_PACK` / `STRICT_SPREAD`
3. 预留资源（资源被标记为已分配）
4. 任务用 `PlacementGroupSchedulingStrategy` 指定 bundle index，调度时只能落在对应 bundle 资源上

> 训练/服务框架（Ray Train、Ray Serve）都会先创建 placement group，保证 worker 拓扑。

---

## 6. 对象管理与跨节点传输

- 每个节点有 Plasma object store（共享内存）
- 对象创建后写入本地 Plasma，并在 GCS 的对象目录登记位置
- 其他节点需要对象时，object manager 通过 **pull** 方式从持有节点拉取
- 拉取后本地也有一份（多副本），后续读取更快
- object store 满 → **spill 到磁盘**（如果配置了 spill 目录），或触发 OOM/失败

**所有权与引用计数**：

- ObjectRef 由 owner 持有，owner 跟踪引用计数
- 下游 worker 通过 `ray.get` / 传参持有引用
- 引用归零 → 对象可以被回收
- owner 挂了 → 对象可能丢失（这是为什么长作业要 checkpoint 到外部存储）

---

## 7. 调度中的关键设计点

| 设计点 | 说明 |
|---|---|
| **Lease 协议** | raylet 向 GCS 申请 worker 租约，而不是 GCS 主动派发，避免重复调度 |
| **本地优先** | 本地 raylet 先尝试调度，减少跨节点通信 |
| **Spillback** | 某节点空闲但无任务时，可从其他节点"借"任务执行（提高利用率） |
| **依赖驱动** | 任务是否可执行由 ObjectRef 依赖就绪决定，不是静态 DAG |
| **Worker 复用** | WorkerPool 复用空闲 worker，减少进程启动开销 |
| **资源逻辑化** | CPU/GPU/自定义资源统一抽象，调度器只按声明匹配 |
| **Owner 模型** | 对象生命周期由创建者管理，容错边界清晰 |

---

## 8. 读懂调度对排障的意义

| 现象 | 源码/机制层面的原因 |
|---|---|
| 任务一直 pending | GCS 找不到满足资源的节点；或 placement group 凑不齐；或节点资源被 Actor 占满 |
| 任务执行慢 | Worker 启动慢（镜像/依赖）、数据拉取慢（跨节点对象传输） |
| object store OOM | 大对象多、引用未释放、spill 未配置 |
| Actor 无法调度 | Actor 资源需求过大或节点亲和限制 |
| 任务重复执行 | 重试机制（task retry）导致副作用重复，需要幂等 |
| 本地性差 | 数据不在计算节点，object manager 跨节点拉取 |

---

## 9. 本章小结

- 提交链路：Python → CoreWorker → 本地 raylet → （不够则）GCS → 目标 raylet → worker
- 任务状态：依赖解析（WAITING_FOR_ARGS → READY）→ 调度 → 执行 → 结果写 Plasma → 通知 owner
- Actor 常驻在固定节点，方法调用不走全局调度
- Placement Group 由 GCS 原子预留资源
- 对象通过 Plasma + object manager 传输，owner 管生命周期
- 理解这些机制能直接指导排障和性能优化

下一章：[集群与调度](02-cluster.md)。
