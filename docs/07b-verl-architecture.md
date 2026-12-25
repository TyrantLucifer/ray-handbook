# 第 7.5 章 · verl 架构详解

> 目标：拆解 verl 的架构，理解 Ray 在 LLM 强化学习里怎么被用起来。verl 是常见的开源 RL 框架（RLHF/RLVR/GRPO）。

---

## 1. verl 是什么

**verl**（Volcano Engine Reinforcement Learning）是一个基于 Ray 的 LLM 强化学习框架，支持：

- **RLHF**（PPO）
- **RLVR**（可验证奖励）
- **GRPO** / DAPO 等
- 分布式训练（FSDP / Megatron）+ 高吞吐推理（vLLM / SGLang）

核心设计：**用 Ray 统一管理训练、推理、rollout 资源**。

---

## 2. 架构总览

```
┌──────────────────────────────────────────────────────────────┐
│ Driver / Trainer (主控进程)                                    │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐   │
│  │ Actor/Rollout│  │ Critic       │  │ Reference Policy │   │
│  │ Worker Group │  │ Worker Group │  │ Worker Group     │   │
│  │ (Ray Actors) │  │ (Ray Actors) │  │ (Ray Actors)     │   │
│  └──────────────┘  └──────────────┘  └──────────────────┘   │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐                          │
│  │ Reward Model │  │ Reward Fn    │                          │
│  │ Worker Group │  │ (规则/verifier)│                         │
│  └──────────────┘  └──────────────┘                          │
└──────────────────────────────────────────────────────────────┘
```

### 角色说明

| 角色 | 作用 |
|---|---|
| **Actor** | 被训练的策略模型，做参数更新 |
| **Rollout** | 用当前模型采样生成轨迹（推理引擎，vLLM/SGLang） |
| **Critic** | PPO 里的价值网络，估计状态价值（GRPO 不需要） |
| **Reference Policy** | 参考策略（通常是 SFT 模型），算 KL 约束，防止跑偏 |
| **Reward Model** | 学出来的偏好打分模型 |
| **Reward Function** | 规则/verifier 判分（RLVR 常用） |

> 在 **GRPO** 里通常没有 Critic，用组内相对优势。

---

## 3. Ray 的使用方式

verl 用 Ray 的 **Worker Group** 管理分布式资源：

- 每个 Worker Group 是一组 Ray Actor，分布在 Ray 集群的不同 GPU 上
- 通过 **Resource Pool** 声明需要的 GPU 数量
- Worker Group 内部做 TP/PP/DP 切分
- Driver 通过 Ray 调用各 Worker Group 的方法

```
Resource Pool (Ray)
  ├── actor_rollout_wg  (N GPU)
  ├── critic_wg         (M GPU)
  ├── ref_wg            (K GPU)
  └── rm_wg             (L GPU)
```

**Hybrid Engine**：rollout 和训练**共享同一组 GPU**，在推理模式和训练模式间切换：

- rollout 时加载 vLLM/SGLang 推理引擎
- 训练时切换回 FSDP/Megatron 训练模式
- 好处：节省 GPU，不需要为推理和训练各准备一套资源
- 代价：切换有开销，权重同步要正确

---

## 4. 一次 GRPO 训练的数据流

```
1. 取一批 prompt（parquet）
2. Actor/Rollout 用当前模型采样 N 条轨迹（group sampling）
   —— 每个 prompt 生成 n 条回答（n = 组大小）
3. Reward 打分
   —— 规则/verifier/RM/judge 给每条轨迹打分
4. 计算组内相对优势
   —— advantage = (reward - group_mean) / group_std
5. 更新 Actor
   —— 策略梯度 + KL 约束（相对 Reference）
6. 周期性评测 / 保存 checkpoint
```

**GRPO 的关键**：同一个 prompt 采样多条（组），组内比较得到优势，省掉 Critic。

---

## 5. 数据格式

verl 的训练数据通常是 parquet，常见字段：

| 字段 | 含义 |
|---|---|
| `prompt` / `messages` | 题目输入 |
| `data_source` | 数据来源/领域 |
| `reward_fn` / `verifier` | 判分方式标识 |
| `extra_info` | 附加信息（答案、测试用例、环境配置等） |

> 判分方式可以是规则函数（数学答案匹配、代码单测）或外部服务（Judge）。

---

## 6. 配置结构（概念）

verl 的配置通常分几块：

```yaml
data:
  train_files: hdfs://.../train.parquet
  val_files: hdfs://.../val.parquet

actor_rollout_ref:
  model:
    path: /path/to/sft_model
  actor:
    optim:
      lr: 1e-6
  rollout:
    n: 8                      # 每组采样数（BoN）
    temperature: 1.0
    engine: vllm

algorithm:
  adv_estimator: grpo         # 优势估计方式
  kl_ctrl:
    kl_coef: 0.001

trainer:
  total_epochs: 1
  n_gpus_per_node: 8
```

> 具体字段名随版本变化，看官方示例配置。

---

## 7. Rollout 与 Harness / 沙盒的关系

在 agent RL 场景里，rollout 不只是"生成文本"：

```
Rollout Worker
  ├── 调模型生成动作/代码
  ├── 通过 Harness 执行工具调用
  ├── 在沙盒里运行代码/命令
  └── 收集轨迹 + 判分
```

这正好对应你之前那本《大模型训练与数据供给》里的：

- **Harness**：agent 运行框架
- **沙盒**：隔离执行环境
- **Judge**：判分器
- **BoN**：rollout 的 `n`

---

## 8. verl 的工程要点

| 点 | 说明 |
|---|---|
| **权重同步** | rollout 引擎和训练引擎之间要同步权重（hybrid engine 或独立同步） |
| **长尾轨迹** | 某些题生成很长，需要超时/截断/动态 batching |
| **吞吐瓶颈** | rollout 往往比训练慢，需要优化推理引擎和调度 |
| **资源分配** | 训练 GPU / rollout GPU 怎么分，是否 colocate |
| **判分异步** | 判分可以异步/独立服务，避免阻塞 rollout |
| **容错** | Worker 挂了重调度，轨迹落盘防丢 |

---

## 9. 和其他框架对比

| 框架 | 特点 |
|---|---|
| **verl** | Ray + FSDP/Megatron + vLLM/SGLang，工程化好，社区活跃 |
| **OpenRLHF** | 基于 Ray/DeepSpeed，较早的 RLHF 框架 |
| **TRL** | HuggingFace 的 RL 库，简单易用，适合小规模 |
| **RLlib** | 通用 RL 框架，不是专为 LLM 设计 |

---

## 10. 本章小结

- verl = Ray 管理 Worker Group + FSDP/Megatron 训练 + vLLM/SGLang 推理
- 角色：Actor/Rollout、Critic、Reference、Reward
- Hybrid Engine 让训练和推理共享 GPU
- GRPO：组内采样 → 打分 → 组内相对优势 → 更新
- agent RL 的 rollout 会结合 Harness 和沙盒

下一章：[Ray 与 LLM/RL](07-rl-and-llm.md)。
