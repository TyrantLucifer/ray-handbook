# 第 10 章 · 学习路径与资源

> 读完这本书之后，怎么继续深入。

---

## 1. 先动手跑起来

```bash
pip install "ray[default]"
```

```python
import ray

ray.init()

@ray.remote
def f(x):
    return x * x

print(ray.get([f.remote(i) for i in range(10)]))
```

打开 Dashboard（`ray.init()` 会打印地址），看任务、Actor、资源。

---

## 2. 按方向深入

### 方向 A：数据平台 / 数据供给

1. Ray Core：Task / Actor / ObjectRef / object store
2. Ray Data：Dataset、map_batches、streaming、repartition
3. 集群与调度：`ray status`、Placement Group、KubeRay
4. 实战：用 Ray Data 写一个 parquet → 过滤 → tokenize → 写回的流水线
5. 对比：同一个任务用 Spark 和 Ray Data 各写一遍，体会差异

### 方向 B：训练 / RL 平台

1. Ray Core + Ray Train
2. verl / RLlib 架构图，理解 Rollout Worker / Trainer / Judge 的关系
3. Ray Serve + vLLM 做推理/Judge 服务
4. 实战：搭一个最小的 rollout + judge + 数据落盘流程

### 方向 C：平台运维

1. 集群架构：GCS / raylet / object store
2. KubeRay：RayCluster / RayJob / RayService
3. 监控：Prometheus + Grafana + Dashboard
4. 排障：pending、OOM、GPU 利用率低

---

## 3. 推荐资源

| 主题 | 资源 |
|---|---|
| 官方文档 | https://docs.ray.io/ |
| Ray Core 入门 | 官方 "Ray Core" tutorials |
| Ray Data | 官方 "Ray Data" 文档与示例 |
| Ray Train | 官方 "Ray Train" + TorchTrainer 示例 |
| Ray Serve | 官方 "Ray Serve" + LLM 示例 |
| RL 框架 | verl 文档与架构图 |
| KubeRay | https://docs.ray.io/en/latest/cluster/kubernetes/ |

---

## 4. 结合你本职工作的三件事

1. **把一条刷数流程画成 Ray 架构图**：driver、rollout actor、judge、trainer 分别是什么
2. **用 Ray Data 写一个数据质检/统计任务**：去重率、长度分布、格式合法率
3. **搭一个最小 Ray Serve Judge 服务**：输入轨迹、输出 reward

---

## 5. 记住三句话

1. **Ray = 通用分布式 Python 运行时**，Task/Actor/ObjectRef 是地基
2. **上层框架都建立在 Ray Core 之上**：Data/Train/Tune/Serve/RLlib
3. **在 LLM 链路里，Ray 的核心价值是细粒度调度 + 有状态 Actor + CPU/GPU 统一资源**

祝学习顺利。有问题可以随时回来翻这本书。
