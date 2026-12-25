# 第 2.5 章 · Ray Core 进阶

> 目标：补上 Ray Core 里真正影响生产稳定性和性能的细节：序列化、对象溢出、runtime_env、作业提交、异步与流式。

---

## 1. 序列化与对象传递

Ray 在进程间传对象，需要序列化。理解这点能帮你避免很多性能和报错问题。

| 场景 | 机制 |
|---|---|
| 小对象 | pickle / cloudpickle 序列化后走网络或共享内存 |
| 大对象（numpy/arrow/torch tensor） | **零拷贝**（Plasma object store 共享内存） |
| 跨节点 | 通过 object manager 拉取 |

```python
# 小对象：直接传参
@ray.remote
def f(x): return x + 1

# 大对象：put 一次，多处共享
big = ray.put(large_numpy_array)
refs = [f.remote(big) for _ in range(1000)]
```

**常见坑**：

- **在循环里反复传大对象** → 每次都序列化/传输，慢
- **传不可序列化的对象**（数据库连接、锁、lambda 里捕获的复杂对象）→ 报错
- **对象太大超过 object store** → 溢出到磁盘（spilling），性能骤降甚至 OOM

---

## 2. Object Spilling（对象溢出）

当 object store 满了，Ray 可以把对象溢出到本地磁盘：

```bash
ray start --head --object-spill-directory=/mnt/nvme/ray_spill
```

- 溢出会显著变慢，**它是保护机制，不是解决方案**
- 真正该做的是：减少大对象、及时释放、控制并发、增大 object store 内存

释放对象：

```python
del ref          # 释放引用
# 或 ray.get 后不再持有
```

---

## 3. runtime_env：运行环境

Ray 支持给任务/Actor 指定运行环境（依赖、环境变量、工作目录）：

```python
import ray

ray.init(
    runtime_env={
        "pip": ["requests==2.31.0", "numpy"],
        "env_vars": {"MY_ENV": "value"},
        "working_dir": "./my_project",
    }
)
```

也可以按任务指定：

```python
@ray.remote(runtime_env={"pip": ["pandas"]})
def f(): ...
```

**生产建议**：

- 依赖尽量**预装进镜像**，不要运行时 pip install（慢、不稳定、网络问题）
- `working_dir` 适合小项目，大目录会打包传输很慢
- 环境变量可用于配置，但敏感凭证走平台注入

---

## 4. 作业提交（Job Submission）

除了在 driver 里直接 `ray.init()`，还可以向集群提交作业：

```bash
ray job submit --address=http://<head>:8265 \
  --working-dir ./my_job \
  -- python main.py
```

- 适合生产：driver 独立进程，作业可查询状态、看日志
- KubeRay 下用 **RayJob** CRD 提交
- 注意：driver 挂了作业就失败，长作业要设计 checkpoint

---

## 5. 异步与流式

### 异步 Actor

```python
import asyncio
from ray import serve

@ray.remote
class AsyncWorker:
    async def fetch(self, url):
        await asyncio.sleep(0.1)
        return url

w = AsyncWorker.options(max_concurrency=100).remote()
refs = [w.fetch.remote(f"u{i}") for i in range(1000)]
```

适合 IO 密集（调用网关、读写对象存储、请求模型服务）。

### 流式返回（Generator）

Ray 支持 task 返回 generator，逐步产出结果：

```python
@ray.remote
def stream():
    for i in range(10):
        yield i

for item in stream.remote():
    print(item)
```

适合流式处理、大结果分片返回。

---

## 6. 调度策略与资源细节

- **默认调度**：按资源找节点，尽量本地
- **`scheduling_strategy`**：可指定 `SPREAD`、`PACK`、节点亲和、placement group
- **`resources`**：自定义资源（如 `{"accelerator_type": 1}`）
- **`max_concurrency`**：Actor 并发
- **`num_cpus` 默认值**：Task 默认 1 CPU，Actor 默认 0 CPU（调度时注意）

```python
@ray.remote(num_cpus=1, scheduling_strategy="SPREAD")
def f(): ...
```

---

## 7. 容错细节

| 情况 | 行为 | 应对 |
|---|---|---|
| Task 抛异常 | 默认重试，最终抛出 | 捕获异常、设 `max_retries` |
| Actor 方法抛异常 | 方法失败，Actor 存活 | 重试逻辑 |
| Actor 进程崩溃 | 默认不重启 | `max_restarts` |
| 节点故障 | 该节点任务/对象丢失 | lineage 重算（如果可能）+ 外部 checkpoint |
| Driver 挂了 | 整个作业失败 | 作业提交 + checkpoint |

**幂等性**：重试会导致副作用重复（比如重复写文件、重复发请求）。生产任务要设计成幂等。

---

## 8. 调试技巧

```python
# 看当前节点资源
ray.nodes()
ray.cluster_resources()
ray.available_resources()

# 看对象引用
ray.get(ref)
ray.wait(refs, timeout=1)

# 本地单机调试
ray.init(num_cpus=2, local_mode=True)   # 单进程模式，便于 pdb 调试（注意行为差异）
```

> `local_mode` 只适合调试小逻辑，性能/并发行为和集群模式不同。

---

## 9. 本章小结

- 大对象走 object store，避免循环传大对象和无限堆积
- 依赖预装镜像，`runtime_env` 谨慎用
- 生产用 `ray job submit` / RayJob，长作业要 checkpoint
- 异步 Actor 适合 IO 密集，generator 适合流式
- 容错靠重试 + 幂等 + 外部 checkpoint

下一章：[集群与调度](02-cluster.md)。
