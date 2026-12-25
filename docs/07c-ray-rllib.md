# 第 7.6 章 · RLlib 与传统强化学习

> 目标：了解 RLlib 是什么、和 LLM RL 的区别，避免把 RLlib 和 verl 搞混。

---

## 1. RLlib 是什么

RLlib 是 Ray 官方的**通用强化学习库**，面向传统 RL（游戏、控制、推荐、机器人等）：

- 环境（Environment）：`gym` / `gymnasium` 接口
- 策略（Policy）：神经网络
- 算法：PPO、DQN、A3C、SAC 等
- 分布式采样：多个 rollout worker 并行跑环境

```python
from ray.rllib.algorithms.ppo import PPOConfig

config = (
    PPOConfig()
    .environment("CartPole-v1")
    .training(lr=0.001)
    .env_runners(num_env_runners=4)
)
algo = config.build()
for i in range(10):
    result = algo.train()
    print(result["env_runners"]["episode_return_mean"])
```

---

## 2. 核心概念

| 概念 | 说明 |
|---|---|
| **Environment** | RL 环境，遵循 gym 接口 |
| **EnvRunner** | 并行跑环境的 worker（旧版叫 RolloutWorker） |
| **Policy** | 策略网络 |
| **Algorithm** | 训练算法（PPO/DQN/…） |
| **SampleBatch** | 采样数据 |
| **AlgorithmConfig** | 配置对象 |

---

## 3. RLlib vs verl（LLM RL）

| 维度 | RLlib | verl |
|---|---|---|
| 面向 | 传统 RL（环境交互） | LLM RL（文本生成） |
| 动作空间 | 离散/连续动作 | token 序列 |
| 环境 | gym 环境 | Harness + 沙盒 + 判分 |
| 推理 | 小网络 | vLLM/SGLang 大模型 |
| 训练 | 小模型 | FSDP/Megatron 大模型 |
| 判分 | reward 函数 | 规则/verifier/RM/judge |
| 典型场景 | 游戏、控制、推荐 | RLHF、RLVR、agent RL |

**为什么 LLM RL 更多用 verl 而不是 RLlib**：

- LLM 的动作空间是词表级 token 生成，推理需要专门的高吞吐引擎
- 需要和 FSDP/Megatron 训练框架深度集成
- 需要处理超长序列、多轮工具调用、沙盒
- RLlib 设计目标是通用 RL，不是 LLM 特化

> 了解 RLlib 有助于理解 RL 通用概念（policy、rollout、advantage），但做 LLM RL 时主要看 verl/OpenRLHF/TRL。

---

## 4. 通用 RL 概念（理解 LLM RL 也用得上）

| 概念 | 说明 |
|---|---|
| **State / Observation** | 环境状态 |
| **Action** | 动作 |
| **Reward** | 奖励 |
| **Policy** | 策略（状态→动作分布） |
| **Value Function** | 状态价值估计 |
| **Advantage** | 动作比平均好多少 |
| **On-policy / Off-policy** | 是否用当前策略采样 |
| **Exploration** | 探索（如 temperature、epsilon） |

在 LLM RL 里：

- State = 当前上下文
- Action = 下一个 token（或整段回复）
- Reward = judge/verifier 打分
- Policy = 被训练的模型
- Advantage = 轨迹相对好坏

---

## 5. 本章小结

- RLlib = Ray 的通用 RL 库，面向 gym 环境和传统 RL
- verl 面向 LLM RL，用 vLLM/SGLang + FSDP/Megatron
- RL 通用概念（policy/reward/advantage）是相通的

下一章：[Ray 与 LLM/RL](07-rl-and-llm.md)。
