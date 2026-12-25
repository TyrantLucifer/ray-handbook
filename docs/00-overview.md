# 第 0 章 · Ray 全景地图

> 目标：理解 Ray 为什么存在、核心抽象是什么、生态里每个子框架解决什么问题。

---

## 1. 为什么需要 Ray

在 Ray 之前，做分布式 Python 计算通常意味着：

- 写一堆 `multiprocessing` / `celery` / `mpi` 代码，自己管调度、容错、资源
- 数据用 Spark，训练用 torchrun，服务用 Flask，RL 用自研——**一套业务四套系统**
- GPU 资源难统一调度：训练占着卡，数据处理用 CPU，推理又要另一套

Ray 的定位：**一个统一的分布式计算底座**，让你用 Python 函数/类就能做：

- 分布式数据处理（Ray Data）
- 分布式训练（Ray Train）
- 超参搜索（Ray Tune）
- 在线服务/推理（Ray Serve）
- 强化学习（RLlib）
- 自定义分布式逻辑（Ray Core）

一句话：**Ray 把"写分布式程序"变成"给 Python 函数/类加个装饰器"**。

---

## 2. 核心抽象（先记住三个词）

| 抽象 | 是什么 | 类比 |
|---|---|---|
| **Task** | 一次远程函数调用 `@ray.remote def f()` | 一个无状态 job |
| **Actor** | 一个远程有状态对象 `@ray.remote class A` | 一个有状态 service/worker |
| **ObjectRef** | 远程结果的引用，`ray.get(ref)` 取结果 | Future / 异步句柄 |

```python
import ray

@ray.remote
def add(x, y):
    return x + y

ref = add.remote(1, 2)     # 异步提交，返回 ObjectRef
print(ray.get(ref))        # 3
```

所有 Ray 上层框架，底层都是 Task + Actor + ObjectRef。

---

## 3. 生态全景

```
┌────────────────────────────────────────────────────────────┐
│                        Ray 应用层                           │
│  Ray Data   Ray Train   Ray Tune   Ray Serve   RLlib        │
│  (数据处理)  (分布式训练) (超参搜索)  (在线服务)   (强化学习)   │
├────────────────────────────────────────────────────────────┤
│                        Ray Core                            │
│        Task / Actor / ObjectRef / 调度 / 对象存储            │
├────────────────────────────────────────────────────────────┤
│                   Ray Cluster (GCS / raylet)               │
├────────────────────────────────────────────────────────────┤
│               K8s / 物理机 / 云  (KubeRay)                  │
└────────────────────────────────────────────────────────────┘
```

| 组件 | 解决什么 | 对应你熟悉的 |
|---|---|---|
| **Ray Core** | 通用分布式任务/有状态服务 | 自研分布式框架 |
| **Ray Data** | 分布式数据处理、清洗、预处理 | Spark / Flink 批处理 |
| **Ray Train** | 分布式训练（PyTorch 等） | torchrun / Horovod |
| **Ray Tune** | 超参搜索、实验调度 | Optuna / 自研调参平台 |
| **Ray Serve** | 在线推理、模型服务、组合服务 | Flask + K8s + 自研推理服务 |
| **RLlib** | 强化学习训练框架 | 自研 RL 平台 |

---

## 4. Ray 在 LLM 训练链路里的位置

结合你之前那本《大模型训练与数据供给》：

```
数据清洗/去重/去污   → Ray Data（或 Spark）
tokenize/预处理      → Ray Data
分布式训练           → Ray Train（底层还是 PyTorch FSDP/DeepSpeed）
超参实验             → Ray Tune
RL rollout 采样      → Ray（verl 等 RL 框架基于 Ray 调度 rollout worker）
agent 沙盒执行       → Ray Actor 管理沙盒/环境
在线推理 / Judge     → Ray Serve（vLLM 等）
```

> 特别是 **RL / 刷数** 场景：需要成百上千个 rollout worker 并行跑不同题目、不同 Harness、不同沙盒，这正是 Ray 的强项——**细粒度、动态、带 GPU 资源声明的并行调度**。

---

## 5. Ray 和 Spark 怎么选

| 场景 | 更合适 |
|---|---|
| 纯 SQL / 大规模表处理 | Spark |
| Python 原生、复杂逻辑、混合 GPU | Ray Data / Ray Core |
| 训练/推理/RL/在线服务 | Ray |
| 超低延迟流处理 | Flink |
| 需要统一调度 CPU+GPU、训练+数据+服务 | Ray |

现实中很多团队是**混用**：Spark 做数仓/离线清洗，Ray 做 LLM 数据处理、训练、rollout、服务。

---

## 6. 本章小结

- Ray = 通用分布式 Python 运行时，统一数据、训练、调参、服务、RL
- 三个核心抽象：Task、Actor、ObjectRef
- 上层框架都建立在 Ray Core 之上
- 在 LLM 链路里，Ray 主要承担**数据预处理、训练编排、RL rollout、在线服务**

下一章：[Ray Core 基础](01-ray-core.md)。
