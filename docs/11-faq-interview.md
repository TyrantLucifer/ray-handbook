# 第 11 章 · 常见问答与自测

> 目标：用 Q&A 形式检验理解，也方便开会/面试前快速过一遍。

---

## 基础概念

**Q1：Ray 和 Spark 的核心区别是什么？**  
Spark 是面向数据流的 DAG 引擎（JVM，SQL/数仓强）；Ray 是通用分布式 Python 运行时，支持无状态 Task、有状态 Actor、GPU、在线服务、训练、RL。Ray 不假设你在算数据。

**Q2：Task 和 Actor 怎么选？**  
无状态并行计算用 Task；需要常驻状态（模型实例、沙盒、环境、worker）用 Actor。

**Q3：ObjectRef 是什么？**  
远程结果的引用句柄。`.remote()` 立即返回 ObjectRef，`ray.get()` 阻塞取结果。ObjectRef 可以直接传给下游 task 自动建立依赖。

**Q4：Ray 的 object store 是什么？**  
节点内共享内存（Plasma），存远程调用产生的对象。大对象零拷贝共享，但容量有限，满了会 spill 到磁盘甚至 OOM。

**Q5：Placement Group 解决什么问题？**  
预留成组资源，保证一组 task/actor 同时拿到资源（训练要 8 卡同机、服务要固定拓扑）。

---

## 上层框架

**Q6：Ray Data 和 Spark 怎么选？**  
纯 SQL/数仓用 Spark；Python 原生、GPU 推理打标、和训练/RL 打通用 Ray Data。实际常混用。

**Q7：Ray Data 的 map_batches 和 map 区别？**  
map 逐行，map_batches 按 batch（可设 batch_size、batch_format、num_gpus），更适合向量化/GPU 计算。

**Q8：Ray Train 和 torchrun 区别？**  
底层训练一样（DDP/FSDP/DeepSpeed），Ray Train 负责编排：资源、数据分片、checkpoint、容错、和 Ray 生态集成。

**Q9：Ray Tune 的 ASHA 是什么？**  
异步连续减半：先跑一小段，淘汰差的 trial，把资源留给好的，省算力。

**Q10：Ray Serve 的 batching 是什么？**  
把短时间多个请求合成一个 batch 推理，提高 GPU 吞吐。

---

## LLM / RL

**Q11：为什么 RL/刷数需要 Ray？**  
任务细粒度、动态、资源异构（CPU 沙盒 + GPU 推理）、需要常驻状态（Actor）、需要统一调度。

**Q12：刷数里的 BoN 和 Ray 什么关系？**  
BoN=8 就是每个题目 fan-out 8 个 rollout 任务，由 Ray 并行调度到不同 worker。

**Q13：verl 里 Hybrid Engine 是什么？**  
rollout 和训练共享同一组 GPU，在推理引擎（vLLM/SGLang）和训练模式（FSDP/Megatron）之间切换，节省资源。

**Q14：GRPO 和 PPO 区别？**  
GRPO 对同一 prompt 采样一组，组内比较算优势，不需要 Critic 网络；PPO 需要 Critic 估计价值。

**Q15：RLlib 和 verl 区别？**  
RLlib 是通用 RL（gym 环境、传统算法）；verl 面向 LLM RL（vLLM/SGLang + FSDP/Megatron + 长序列/agent）。

---

## 生产与排障

**Q16：任务一直 pending 怎么查？**  
`ray status` 看资源，`ray list actors` 看是否有僵尸 Actor，检查资源声明和 Placement Group。

**Q17：OOM 有哪些来源？**  
object store 满、worker 处理数据太大、driver 拉全量数据、GPU batch 太大。

**Q18：GPU 利用率低怎么排查？**  
数据供给慢、batching 没开、worker 不够、长尾任务、模型重复加载、调度开销。

**Q19：生产怎么部署 Ray？**  
KubeRay：RayCluster / RayJob / RayService，镜像预构建，接 Prometheus 监控和集中日志。

**Q20：Ray 任务重试会有什么问题？**  
副作用可能重复执行，任务要设计成幂等。

---

## 自测：能回答这些就说明入门了

1. 用一句话解释 Ray 是什么
2. Task、Actor、ObjectRef 分别是什么，各举一个例子
3. Ray Data 和 Spark 的区别，什么时候用哪个
4. Ray Train 底层用什么训练框架，它自己负责什么
5. 刷数提报里的 BoN、Harness、Judge 在 Ray 架构里对应什么
6. GPU 利用率低的三个可能原因
7. KubeRay 三个 CRD 分别是什么
8. object store 满了会发生什么，怎么处理

---

## 本章小结

- 概念题重点：Task/Actor、Object store、Placement Group、Ray Data vs Spark、Ray Train vs torchrun
- LLM 题重点：rollout worker、verl、hybrid engine、GRPO
- 排障题重点：pending、OOM、GPU 利用率、幂等

下一章：[学习路径与资源](10-learning-path.md)。
