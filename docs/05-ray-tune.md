# 第 5 章 · Ray Tune

> 目标：理解 Ray Tune 怎么做超参搜索和实验调度。

---

## 1. Ray Tune 是什么

Ray Tune 是**分布式超参搜索（HPO）和实验调度**库：

- 定义搜索空间
- 并行跑多个 trial（每组超参一个 trial）
- 用调度算法决定先跑哪些、早停哪些
- 收集指标、选最优

```python
from ray import tune

def trainable(config):
    model = build_model(lr=config["lr"], dropout=config["dropout"])
    for epoch in range(10):
        loss = train_one_epoch(model)
        tune.report({"loss": loss})

tuner = tune.Tuner(
    trainable,
    param_space={
        "lr": tune.loguniform(1e-5, 1e-2),
        "dropout": tune.uniform(0.0, 0.5),
    },
    tune_config=tune.TuneConfig(num_samples=20),
)
results = tuner.fit()
best = results.get_best_result(metric="loss", mode="min")
```

---

## 2. 核心概念

| 概念 | 说明 |
|---|---|
| **Search Space** | 超参取值范围（uniform/loguniform/choice/grid） |
| **Trial** | 一组超参对应的一次训练 |
| **Scheduler** | 决定怎么跑 trial、怎么早停（ASHA/PBT 等） |
| **Search Algorithm** | 怎么选下一组超参（随机/Bayesian/Optuna） |
| **Tuner** | 统一入口，管理整个搜索过程 |
| **Result** | 每个 trial 的指标和 checkpoint |

---

## 3. 常见搜索空间

```python
param_space = {
    "lr": tune.loguniform(1e-5, 1e-2),      # 对数均匀
    "batch_size": tune.choice([8, 16, 32]), # 离散
    "weight_decay": tune.uniform(0.0, 0.1), # 均匀
    "layers": tune.grid_search([2, 4, 8]),  # 网格
}
```

---

## 4. 调度算法

| 算法 | 作用 |
|---|---|
| **FIFO** | 先来先跑（基线） |
| **ASHA** | 异步连续减半：早停差的 trial，把资源留给好的 |
| **PBT** | 种群训练：表现差的 trial 复制表现好的参数并扰动 |
| **HyperBand** | 多保真度早停 |

**ASHA 是最常用的**：先跑一小段，按指标淘汰差的，好的继续跑更多轮。省算力。

```python
tune_config=tune.TuneConfig(
    scheduler=ray.tune.schedulers.ASHAScheduler(
        max_t=100, grace_period=10, reduction_factor=3
    ),
)
```

---

## 5. 和 Ray Train 结合

Tune 可以直接调度 Ray Train 的 Trainer：

```python
from ray.train.torch import TorchTrainer

tuner = tune.Tuner(
    tune.with_resources(
        TorchTrainer(
            train_loop_per_worker=train_loop,
            scaling_config=ScalingConfig(num_workers=4, use_gpu=True),
        ),
        resources={"cpu": 4, "gpu": 4},
    ),
    param_space={"train_loop_config": {"lr": tune.loguniform(1e-5, 1e-2)}},
    tune_config=tune.TuneConfig(num_samples=10),
)
```

---

## 6. 和 Optuna 对比

| 维度 | Optuna | Ray Tune |
|---|---|---|
| 定位 | HPO 库 | 分布式实验调度 |
| 分布式 | 需配置 | 原生 |
| 早停/调度 | 有 pruner | ASHA/PBT 等 |
| 与训练框架集成 | 手动 | 与 Ray Train/Data 打通 |
| 适合 | 单机/中小规模调参 | 集群级大规模实验 |

实践中两者也能结合（Tune 用 Optuna 作为 search algorithm）。

---

## 7. 常见坑

1. **搜索空间太大**：组合爆炸，先小范围粗搜再细化
2. **指标上报不及时**：不 `report` 就没法早停
3. **checkpoint 不存**：无法恢复 trial
4. **资源声明过大**：trial 一直 pending
5. **只调超参不调数据**：数据配比/清洗策略往往比超参更重要

---

## 8. 本章小结

- Ray Tune = 分布式超参搜索 + 实验调度
- 核心：Search Space + Trial + Scheduler（ASHA）+ Search Algorithm
- 与 Ray Train/Data 原生集成，适合集群级实验
- 别只迷信调参，数据质量/配比同样关键

下一章：[Ray Serve](06-ray-serve.md)。
