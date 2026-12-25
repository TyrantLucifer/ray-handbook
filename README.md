# Ray 扫盲与实战指南

> 写给开发出身、有大数数据背景、正在做模型训练数据与平台的同学。
> 目标：理解 Ray 为什么存在、每个子框架解决什么问题，以及它在 LLM 训练链路里的位置。

在线阅读（GitHub Pages）：https://tyrantlucifer.github.io/ray-handbook/

## 本书讲什么

- **Ray Core**：Task / Actor / ObjectRef / 对象存储 / 动态任务图 / 进阶特性 / 源码级调度流程
- **集群与调度**：Head/Worker、GCS、raylet、Placement Group、KubeRay
- **Ray Data**：分布式数据处理，含完整清洗实战
- **Ray Train**：分布式训练，和 torchrun/FSDP 的关系
- **Ray Tune**：超参搜索
- **Ray Serve**：在线推理与 Judge 服务
- **KubeRay 部署**：RayCluster / RayJob / RayService
- **Ray 与 LLM/RL**：rollout、verl 架构详解、RLlib、刷数提报的 Ray 视角、刷数平台从 0 到 1、Ray vs Spark 做 LLM Judge
- **生态集成**：HDFS / Arrow / Spark / vLLM
- **生产实践与排障**、**常见问答与自测**、术语表、学习路径

## 怎么读

- 只想快速上手：`Ray 全景地图` → `Ray Core 基础` → `Ray Data` → `术语表`
- 做数据平台：`Ray 全景地图` → `Ray Core` → `集群与调度` → `Ray Data` → `生产实践`
- 做训练/RL 平台：`Ray 全景地图` → `Ray Core` → `Ray Train` → `Ray 与 LLM/RL` → `生产实践`

## 本地预览

```bash
pip install mkdocs-material
mkdocs serve
```

## 部署

推送到 `main` 分支后，GitHub Actions 会自动构建并发布到 GitHub Pages。
