# 第 4 章 · Ray Train

> 目标：理解 Ray Train 如何做分布式训练，以及它和 torchrun / FSDP / DeepSpeed 的关系。

---

## 1. Ray Train 是什么

Ray Train 是在 Ray 之上做**分布式训练编排**的库：

- 负责拉起训练 worker、分配 GPU、切分数据、同步 checkpoint
- 底层仍然是 PyTorch（DDP / FSDP / DeepSpeed / Megatron）
- 提供统一的 Trainer API 和容错/弹性能力

```python
from ray.train.torch import TorchTrainer
from ray.train import ScalingConfig

def train_loop_per_worker(config):
    model = build_model()
    model = ray.train.torch.prepare_model(model)
    for batch in ray.train.get_dataset_shard("train").iter_torch_batches(batch_size=8):
        loss = model(**batch)
        loss.backward()
        optimizer.step()

trainer = TorchTrainer(
    train_loop_per_worker=train_loop_per_worker,
    scaling_config=ScalingConfig(num_workers=8, use_gpu=True),
    datasets={"train": ds},
)
result = trainer.fit()
```

---

## 2. 核心概念

| 概念 | 说明 |
|---|---|
| **ScalingConfig** | 声明 worker 数量、是否用 GPU、资源 |
| **train_loop_per_worker** | 每个 worker 上跑的训练循环 |
| **prepare_model** | 自动套 DDP/FSDP 等分布式包装 |
| **get_dataset_shard** | 拿到分给自己的数据分片 |
| **Checkpoint** | 保存/恢复模型，支持容错 |
| **Result** | 训练结果与指标 |

---

## 3. 数据切分

Ray Train 会自动把 Dataset 按 worker 切分：

```python
shard = ray.train.get_dataset_shard("train")
for batch in shard.iter_torch_batches(batch_size=8):
    ...
```

- 每个 worker 只看到自己那份数据
- 支持流式读取，不用一次性加载
- 可以设置 `dataloader_type="torch"` 或使用自定义 DataLoader

---

## 4. 和 torchrun 的关系

| 维度 | torchrun | Ray Train |
|---|---|---|
| 启动方式 | 每节点起进程 | Ray 统一调度 |
| 资源管理 | 靠外部（K8s/slurm） | Ray 集群 |
| 弹性 | 需额外改造 | 支持弹性扩缩/容错 |
| 与 Data/Tune/Serve 集成 | 需自建 | 原生打通 |
| 底层训练 | 相同（DDP/FSDP/DeepSpeed） | 相同 |

**关键**：Ray Train 不替代 FSDP/DeepSpeed，它只是**编排层**，把分布式训练的启动、资源、数据、checkpoint、容错统一管起来。

---

## 5. 底层并行策略

Ray Train 支持多种后端：

- **TorchDistributed**（默认 DDP/FSDP）
- **FSDP**：`ScalingConfig` + 参数设置
- **DeepSpeed**：通过 `DeepSpeedTrainer`
- **Megatron**：大规模模型
- **HF Transformers**：`TransformersTrainer`

> 大模型预训练/中训练通常还是用 Megatron/自研框架 + Ray 做编排；Ray Train 更常见于中规模 SFT/微调。

---

## 6. Checkpoint 与容错

```python
from ray.train import Checkpoint

ckpt = Checkpoint.from_dict({"model": model.state_dict()})
ray.train.report({"loss": loss.item()}, checkpoint=ckpt)
```

- 定期 `report` 指标和 checkpoint
- worker 挂了，Ray Train 会尝试恢复（可配 `failure_config`）
- checkpoint 存到外部存储（HDFS/S3）更可靠

---

## 7. 常见坑

1. **`prepare_model` 忘记调用**：模型没被分布式包装，多卡各训各的
2. **数据没有分片**：每个 worker 读全量数据，重复训练
3. **batch_size 是 per-worker 的**：global batch = per-worker × num_workers
4. **checkpoint 太大/太频繁**：拖慢训练，注意异步/间隔
5. **GPU 资源声明不对**：`use_gpu=True` 但集群没 GPU 会 pending
6. **学习率没按 global batch 调**：worker 多了 batch 变大，LR 可能要调

---

## 8. 本章小结

- Ray Train = 分布式训练的编排层，底层还是 PyTorch/FSDP/DeepSpeed
- 核心：ScalingConfig + train_loop_per_worker + dataset shard + checkpoint
- 相比 torchrun：资源、数据、容错、和 Ray 生态打通
- 大规模预训练仍多用 Megatron，Ray Train 常见于 SFT/微调

下一章：[Ray Tune](05-ray-tune.md)。
