# 第 1 章 · Ray Core 基础

> 目标：掌握 Task / Actor / ObjectRef / 对象存储 / 资源声明 / 容错，这是理解所有上层框架的基础。

---

## 1. 初始化与本地运行

```python
import ray

ray.init()          # 本地起一个 Ray 集群（单机多进程）
# ray.init(address="auto")   # 连接到已有集群
```

`ray.init()` 会在本地启动一个 head 节点 + 若干 worker 进程。打印的 Dashboard 地址可以在浏览器里看任务、Actor、资源。

---

## 2. Task：远程无状态函数

```python
@ray.remote
def process(x):
    return x * 2

refs = [process.remote(i) for i in range(10)]   # 并行提交
results = ray.get(refs)                          # 等结果
```

要点：

- `.remote()` **异步提交**，立即返回 `ObjectRef`
- `ray.get(ref)` 阻塞取结果；`ray.get([ref1, ref2])` 批量取
- 函数内部可以再调用 `.remote()`，形成**动态任务图**
- Task 是无状态的，适合数据并行

### 资源声明

```python
@ray.remote(num_cpus=2, num_gpus=1)
def train_step(x):
    ...
```

Ray 调度器会按资源声明找有资源的节点。

---

## 3. Actor：远程有状态对象

```python
@ray.remote
class Counter:
    def __init__(self):
        self.n = 0
    def inc(self):
        self.n += 1
        return self.n

c = Counter.remote()
print(ray.get(c.inc.remote()))  # 1
print(ray.get(c.inc.remote()))  # 2
```

要点：

- Actor 有一个常驻进程，持有状态
- 方法调用默认串行执行（同一 Actor 内），保证状态一致性
- 适合：有状态服务、模型实例、环境/沙盒、参数服务器、rollout worker
- 可以声明 `max_concurrency` 支持并发方法调用

**Task vs Actor 怎么选**：

| | Task | Actor |
|---|---|---|
| 状态 | 无状态 | 有状态 |
| 生命周期 | 一次调用 | 常驻 |
| 典型场景 | 数据处理、并行计算 | 模型服务、环境、worker |

---

## 4. ObjectRef 与对象存储

- 每个 `.remote()` 返回 `ObjectRef`，结果存放在 **object store**（Plasma，共享内存）
- 大对象（如 numpy 数组、模型权重）通过共享内存传递，避免反复序列化
- `ray.put(obj)` 把对象放进 object store，返回 ref，可被多个 task 共享

```python
big = ray.put(large_array)
refs = [process.remote(big) for _ in range(100)]
```

**重要坑**：

- Object store 有容量上限（默认约为节点内存的 30%），**大对象太多会 OOM / 溢出到磁盘**
- 大对象尽量 `ray.put` 一次共享，不要在循环里重复传
- 用完的 ref 及时释放（`del ref`），否则对象一直占着内存

### 等待与超时

```python
ready, unready = ray.wait(refs, num_returns=1, timeout=5)
ray.get(ref, timeout=10)
```

---

## 5. 依赖与动态任务图

```python
@ray.remote
def a(): return 1

@ray.remote
def b(x): return x + 1

r1 = a.remote()
r2 = b.remote(r1)   # 把 ObjectRef 直接传给下游，自动等依赖
print(ray.get(r2))
```

把 `ObjectRef` 当参数传给另一个 task，Ray 会自动等待它完成，**不用手动 `ray.get`**。这让任务图是**动态生成**的，比静态 DAG 更灵活。

---

## 6. 容错

- **Task 失败**：默认会重试（`max_retries`），也可以捕获异常
- **Actor 失败**：默认不重启，可设置 `max_restarts` 和 `max_task_retries`
- **节点故障**：对象可能丢失，需要从源头重算或持久化到外部存储

```python
@ray.remote(max_retries=3)
def flaky(): ...

@ray.remote(max_restarts=2, max_task_retries=3)
class Worker: ...
```

> 生产里：**checkpoint 到外部存储**（HDFS/S3）比依赖 Ray 内存容错更可靠。

---

## 7. 并发与异步

- Ray 本身是异步执行模型，`.remote()` 不阻塞
- 可以在 driver 里用 `asyncio` 配合 `await ref` 或 `ray.get`
- Actor 内可用 `async def` 方法处理高并发 IO

```python
import asyncio

@ray.remote
class AsyncService:
    async def handle(self, x):
        await asyncio.sleep(0.1)
        return x

s = AsyncService.options(max_concurrency=100).remote()
```

---

## 8. 一个完整小例子

```python
import ray

ray.init()

@ray.remote(num_cpus=1)
def compute(x):
    return x * x

@ray.remote
class Aggregator:
    def __init__(self):
        self.total = 0
    def add(self, v):
        self.total += v
        return self.total

agg = Aggregator.remote()
refs = [compute.remote(i) for i in range(100)]
# 流式聚合
for r in refs:
    agg.add.remote(r)
print(ray.get(agg.add.remote(0)))  # 读取当前值
```

---

## 9. 本章小结

- **Task**：无状态并行函数；**Actor**：有状态常驻对象；**ObjectRef**：远程结果句柄
- 大对象走 object store，注意容量和释放
- 动态任务图通过 ObjectRef 依赖自动串联
- 容错靠重试 + 外部 checkpoint

下一章：[集群与调度](02-cluster.md)。
