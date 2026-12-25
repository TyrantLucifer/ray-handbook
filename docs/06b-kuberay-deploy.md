# 第 6.5 章 · KubeRay 部署实战

> 目标：理解生产里怎么用 KubeRay 管理 Ray 集群、作业和服务。

---

## 1. KubeRay 是什么

KubeRay 是 Ray 官方提供的 **Kubernetes Operator**，用 CRD 管理 Ray 集群：

| CRD | 用途 |
|---|---|
| **RayCluster** | 一套 Ray 集群（head + worker groups） |
| **RayJob** | 提交一次性作业，跑完自动清理 |
| **RayService** | 常驻服务（Ray Serve），支持滚动更新 |

---

## 2. RayCluster 示例

```yaml
apiVersion: ray.io/v1
kind: RayCluster
metadata:
  name: my-ray-cluster
spec:
  rayVersion: '2.x'
  headGroupSpec:
    rayStartParams:
      dashboard-host: '0.0.0.0'
      num-cpus: '0'
    template:
      spec:
        containers:
          - name: ray-head
            image: my-ray-image:latest
            resources:
              limits: {cpu: "4", memory: "16Gi"}
              requests: {cpu: "4", memory: "16Gi"}
            ports:
              - containerPort: 6379   # GCS
              - containerPort: 8265   # Dashboard
              - containerPort: 8000   # Serve
  workerGroupSpecs:
    - groupName: gpu-workers
      replicas: 4
      minReplicas: 1
      maxReplicas: 16
      rayStartParams: {}
      template:
        spec:
          containers:
            - name: ray-worker
              image: my-ray-image:latest
              resources:
                limits: {cpu: "8", memory: "64Gi", nvidia.com/gpu: "1"}
                requests: {cpu: "8", memory: "64Gi", nvidia.com/gpu: "1"}
```

要点：

- **headGroupSpec**：head 节点，跑 GCS/Dashboard
- **workerGroupSpecs**：worker 组，可多组（CPU 组、GPU 组、不同规格）
- **replicas / minReplicas / maxReplicas**：配合 autoscaler 自动扩缩
- 镜像里预装依赖，别运行时安装

---

## 3. RayJob 示例

```yaml
apiVersion: ray.io/v1
kind: RayJob
metadata:
  name: data-cleaning-job
spec:
  entrypoint: python /home/ray/job/main.py
  runtimeEnvYAML: |
    env_vars:
      LOG_LEVEL: INFO
  submissionMode: K8sJobMode
  clusterSelector:
    matchLabels:
      ray.io/cluster: my-ray-cluster
```

提交：

```bash
kubectl apply -f rayjob.yaml
kubectl get rayjob
kubectl logs -f job/rayjob-data-cleaning-job   # 看 driver 日志
```

要点：

- **entrypoint**：driver 脚本
- **submissionMode**：`K8sJobMode`（推荐，driver 独立 Job）或 `SidecarMode`
- **clusterSelector**：复用已有 RayCluster，或让 RayJob 自动创建临时集群

---

## 4. RayService 示例

```yaml
apiVersion: ray.io/v1
kind: RayService
metadata:
  name: judge-service
spec:
  serveConfigV2: |
    applications:
      - name: judge
        import_path: app:judge_app
        deployments:
          - name: Judge
            num_replicas: 2
            ray_actor_options:
              num_gpus: 1
  rayClusterConfig:
    rayVersion: '2.x'
    headGroupSpec: ...
    workerGroupSpecs: ...
```

要点：

- 声明式部署 Serve 应用
- 支持滚动更新（更新配置后自动蓝绿/滚动）
- 适合常驻推理/Judge 服务

---

## 5. 自动扩缩容（Autoscaler）

Ray 集群根据资源需求自动增减 worker 节点。KubeRay 下需要：

1. 在 RayCluster 里配 `minReplicas` / `maxReplicas`
2. Ray 内置 autoscaler（或 KubeRay 的 autoscaler 配置）根据 pending 任务申请扩容
3. K8s 层面扩容出 Pod

关键参数：

- `upscalingMode`：`Default` / `Aggressive` / `Conservative`
- `idleTimeoutSeconds`：空闲多久缩容
- 注意**扩容有冷启动时间**（拉镜像、起 Pod、装依赖），对延迟敏感的服务要预留 minReplicas

---

## 6. 资源与隔离

- **多集群/多 namespace**：不同业务隔离，避免抢资源
- **ResourceQuota**：限制 namespace 总资源
- **GPU 类型**：用节点标签 + `resources` 声明选择 GPU 型号
- **优先级**：K8s PriorityClass 区分在线服务与离线作业

---

## 7. 监控与日志

| 能力 | 方式 |
|---|---|
| Ray Dashboard | 端口 8265，看任务/Actor/资源 |
| 指标 | Prometheus 抓取 Ray 指标（任务数、失败、object store、GPU） |
| 日志 | K8s 日志采集（ELK/内部日志平台） |
| 告警 | pending 任务数、失败率、GPU 利用率、object store 使用率 |
| 事件 | `kubectl describe raycluster` / `kubectl get events` |

---

## 8. 常见排障

| 现象 | 排查 |
|---|---|
| Pod 一直 Pending | K8s 资源不足 / 节点亲和/污点 / ResourceQuota |
| Ray 集群起不来 | 镜像拉取失败、head 端口冲突、GCS 启动失败 |
| RayJob 失败 | 看 driver 日志、entrypoint 路径、runtimeEnv |
| Serve 不健康 | deployment 启动失败、模型加载失败、资源不够 |
| 扩容慢 | 镜像大、节点池不足、autoscaler 配置保守 |
| OOMKilled | Pod memory limit 太小、object store 太大 |

---

## 9. 本章小结

- KubeRay = RayCluster（集群）+ RayJob（作业）+ RayService（服务）
- 镜像预构建、资源声明准确、多组 worker 区分 CPU/GPU
- autoscaler 根据 pending 资源扩缩，注意冷启动
- 监控接 Prometheus，日志集中采集

下一章：[Ray Serve](06-ray-serve.md)。
