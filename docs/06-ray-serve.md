# 第 6 章 · Ray Serve

> 目标：理解 Ray Serve 怎么把模型/逻辑变成可扩缩的在线服务。

---

## 1. Ray Serve 是什么

Ray Serve 是建立在 Ray 之上的**在线服务框架**：

- 把 Python 类/函数变成 **Deployment**（可扩缩的服务副本）
- 自动扩缩容、负载均衡、请求批处理（batching）
- 支持**组合多个 deployment**（ingress → 预处理 → 模型 → 后处理）
- 原生支持 LLM 推理（集成 vLLM 等）

```python
from ray import serve
import requests

@serve.deployment(num_replicas=2, ray_actor_options={"num_gpus": 1})
class MyModel:
    def __init__(self):
        self.model = load_model()
    async def __call__(self, request):
        data = await request.json()
        return self.model(data)

serve.run(MyModel.bind())
```

---

## 2. 核心概念

| 概念 | 说明 |
|---|---|
| **Deployment** | 一个可扩缩的服务单元（类或函数） |
| **Replica** | Deployment 的一个实例（进程/Actor） |
| **Ingress Deployment** | 入口，接收 HTTP 请求并路由到下游 |
| **bind()** | 把 deployment 和参数绑定成可运行的应用 |
| **serve.run / serve deploy** | 本地运行 / 生产部署 |
| **Autoscaling** | 按请求量/队列长度自动增减 replica |
| **Batching** | 把多个请求合成一个 batch 推理，提高吞吐 |

---

## 3. 扩缩容

```python
@serve.deployment(
    num_replicas=2,
    autoscaling_config={
        "min_replicas": 1,
        "max_replicas": 10,
        "target_num_ongoing_requests_per_replica": 5,
    },
)
class Model: ...
```

- 按并发请求数扩缩
- 缩容有冷却时间，避免抖动
- 每个 replica 可以声明 GPU 资源

---

## 4. 请求批处理

```python
@serve.deployment
class BatchedModel:
    @serve.batch(max_batch_size=32, batch_wait_timeout_s=0.01)
    async def __call__(self, requests):
        # requests 是多个请求的列表
        return self.model(requests)
```

把短时间内的多个请求合并成 batch 推理，显著提升 GPU 利用率。

---

## 5. 组合服务（Service Composition）

```python
@serve.deployment
class Preprocess:
    async def __call__(self, req): ...

@serve.deployment
class Model:
    async def __call__(self, req): ...

@serve.deployment
class Ingress:
    def __init__(self, pre, model):
        self.pre = pre
        self.model = model
    async def __call__(self, request):
        x = await self.pre.remote(request)
        return await self.model.remote(x)

app = Ingress.bind(Preprocess.bind(), Model.bind())
serve.run(app)
```

适合：预处理 → 模型推理 → 后处理 → 判分的 pipeline。

---

## 6. LLM 推理

Ray Serve 官方提供 **Ray Serve LLM**，集成 vLLM：

- 用 vLLM 做高吞吐推理
- Ray Serve 做扩缩、路由、多模型部署
- 支持 OpenAI 兼容 API

典型场景：

- 在线推理服务
- **Judge 服务**（Agentic Judge / reward model 打分）
- 批量推理打标（离线也可以用 Ray Data + GPU）

---

## 7. 生产部署

- **KubeRay + RayService**：声明式部署 Ray Serve 应用，支持滚动更新
- **版本管理**：`serve deploy config.yaml` 或 `serve run`
- **监控**：Dashboard、Prometheus 指标（QPS、延迟、队列长度、replica 数）

```yaml
# serve config 示例
applications:
  - name: my-app
    import_path: app:app
    runtime_env: {}
    deployments:
      - name: MyModel
        num_replicas: 2
```

---

## 8. 常见坑

1. **replica 声明 GPU 但不够**：一直 pending，检查集群 GPU
2. **请求处理是同步阻塞**：用 `async def` 提高并发
3. **batching 超时设太大**：延迟变高
4. **扩缩容震荡**：调好 target 并发和冷却时间
5. **模型加载慢**：考虑预加载、共享存储、预热
6. **日志/指标没接**：线上问题难排查

---

## 9. 本章小结

- Ray Serve = 在线服务框架：Deployment + Replica + 自动扩缩 + batching
- 支持服务组合，适合推理/判分 pipeline
- 集成 vLLM 做 LLM 推理，KubeRay RayService 做生产部署
- 和 Ray Data 互补：离线批量用 Data，在线服务用 Serve

下一章：[Ray 与 LLM/RL](07-rl-and-llm.md)。
