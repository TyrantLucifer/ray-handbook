# 第 3.5 章 · Ray Data 清洗实战

> 目标：用 Ray Data 写一条完整的 LLM 数据清洗流水线，覆盖读、过滤、去重、去污、tokenize、统计、写回。

---

## 1. 任务背景

假设你要处理一批原始语料/轨迹数据：

```
输入：hdfs://.../raw/*.parquet   （字段：id, text, source, lang, meta）
目标：清洗后输出 hdfs://.../cleaned/，并产出一份统计报告
步骤：
  1. 格式/编码清洗
  2. 质量过滤
  3. 去重（精确 + 近似）
  4. 去污（去掉与评测集重叠的 n-gram）
  5. tokenize + token 统计
  6. 长度分布统计
  7. 写出
```

---

## 2. 读数据

```python
import ray
from ray.data import read_parquet

ray.init()

ds = read_parquet("hdfs://.../raw/*.parquet")
print(ds.schema())
print(ds.count())
```

> 注意：`count()` 会触发全量扫描，大数据集上很慢，调试时用 `ds.take(10)` 看样本。

```python
print(ds.take(5))
```

---

## 3. 格式清洗

```python
import re

def clean_text(batch):
    # batch 是 pandas DataFrame（batch_format="pandas"）
    batch["text"] = (
        batch["text"]
        .fillna("")
        .str.replace(r"\x00", "", regex=True)
        .str.strip()
    )
    batch = batch[batch["text"].str.len() > 0]
    return batch

ds = ds.map_batches(clean_text, batch_size=256, batch_format="pandas")
```

---

## 4. 质量过滤

### 4.1 启发式规则

```python
def quality_filter(batch):
    t = batch["text"]
    # 长度
    mask = (t.str.len() >= 100) & (t.str.len() <= 100000)
    # 符号比例
    alpha_ratio = t.str.count(r"[A-Za-z\u4e00-\u9fff]") / t.str.len().clip(lower=1)
    mask &= alpha_ratio > 0.3
    # 重复行比例
    mask &= (t.str.count("\n") / t.str.len().clip(lower=1)) < 0.5
    return batch[mask]

ds = ds.map_batches(quality_filter, batch_size=512, batch_format="pandas")
```

### 4.2 模型打分（可选，GPU）

```python
ds = ds.map_batches(
    score_quality_batch,        # 内部用模型给每条文本打分
    batch_size=64,
    num_gpus=0.5,               # 每个 worker 半张卡，可多 worker 共享
    batch_format="pandas",
)
ds = ds.filter(lambda r: r["quality_score"] > 0.6)
```

> 质量打分模型一般用一个小模型/分类器，离线跑一次全量打分。

---

## 5. 去重

### 5.1 精确去重

小规模可以直接用 `groupby`/`distinct` 思路；大规模用哈希 + 外部存储/布隆过滤器。

```python
import hashlib

def add_hash(batch):
    batch["content_hash"] = batch["text"].map(
        lambda s: hashlib.sha1(s.encode("utf-8")).hexdigest()
    )
    return batch

ds = ds.map_batches(add_hash, batch_size=512, batch_format="pandas")
```

然后按 hash 去重（需要全局视图）：

```python
# 方式一：小规模，用 Ray Data groupby
dedup = ds.groupby("content_hash").map_groups(lambda g: g.head(1))

# 方式二：大规模，写出 hash 集合到外部（如 Redis/Bloom filter），
#         或两阶段：先算 hash 分布，再在第二遍过滤
```

### 5.2 近似去重（MinHash）

近似去重通常需要全局 LSH 索引，实践中常用：

- 先用 Ray Data 分布式计算每条文档的 **MinHash 签名**
- 把签名收集/写入外部 LSH 服务或分桶文件
- 再分布式查询/过滤

```python
def minhash_signature(text):
    # 伪代码：用 datasketch 等库计算 MinHash
    from datasketch import MinHash
    m = MinHash(num_perm=128)
    for token in tokenize_ngram(text):
        m.update(token.encode("utf-8"))
    return list(m.hashvalues)

ds = ds.map_batches(
    lambda b: b.assign(sig=b["text"].map(minhash_signature)),
    batch_size=256,
    batch_format="pandas",
)
```

> 生产里去重往往是**独立作业**：先全量算签名并建索引，再过滤。不要硬塞进一条流水线。

---

## 6. 去污（Decontamination）

思路：对评测集的文本建 n-gram 集合/索引，检查训练样本是否命中。

```python
# 1. 离线构建评测集 n-gram 索引（driver 或外部服务）
eval_ngrams = build_eval_ngram_set("hdfs://.../eval/*.parquet", n=13)

# 2. 广播/加载到每个 worker
def is_contaminated(text, n=13):
    toks = tokenize(text)
    for i in range(len(toks) - n + 1):
        if tuple(toks[i:i+n]) in eval_ngrams:
            return True
    return False

ds = ds.map_batches(
    lambda b: b.assign(contaminated=b["text"].map(is_contaminated)),
    batch_size=256,
    batch_format="pandas",
)
ds = ds.filter(lambda r: not r["contaminated"])
```

> 大规模时 n-gram 集合可能很大，考虑：Bloom filter、分片查询、或独立去污服务。

---

## 7. Tokenize 与统计

```python
from transformers import AutoTokenizer

tokenizer = AutoTokenizer.from_pretrained("...")

def tokenize_batch(batch):
    texts = batch["text"].tolist()
    enc = tokenizer(texts, truncation=False, add_special_tokens=False)
    batch["token_count"] = [len(ids) for ids in enc["input_ids"]]
    return batch

ds = ds.map_batches(tokenize_batch, batch_size=512, batch_format="pandas")
```

统计报告：

```python
# 全局统计：用 Ray Data 的聚合
total_tokens = ds.sum("token_count")
print("total tokens:", total_tokens)

# 长度分布：可以采样或分桶统计
sample = ds.take(10000)
```

> `sum`/`mean` 这类聚合在 Ray Data 里会触发全局计算，注意代价。

---

## 8. 写出

```python
ds.write_parquet("hdfs://.../cleaned/")
```

可以指定分区、文件名等（按版本 API 略有差异，查官方文档）。

---

## 9. 完整流水线（串起来）

```python
import ray
from ray.data import read_parquet

ray.init()

ds = (
    read_parquet("hdfs://.../raw/*.parquet")
    .map_batches(clean_text, batch_size=256, batch_format="pandas")
    .map_batches(quality_filter, batch_size=512, batch_format="pandas")
    .map_batches(add_hash, batch_size=512, batch_format="pandas")
    .map_batches(tokenize_batch, batch_size=512, batch_format="pandas")
    .filter(lambda r: not r["contaminated"])
)

ds.write_parquet("hdfs://.../cleaned/")
```

---

## 10. 调优与排障

| 问题 | 处理 |
|---|---|
| 并行度不够 | `ds.repartition(n)` 或调 `parallelism` |
| 单 batch 太大 OOM | 调小 `batch_size` |
| GPU 没吃满 | 检查 `num_gpus`、batch 大小、worker 数 |
| 任务不均（长尾） | 检查数据倾斜，按长度分桶 |
| 读 HDFS 慢 | 增加并行读、检查文件数（小文件问题） |
| 去重/聚合慢 | 独立作业 + 外部索引，避免全量 shuffle |
| 统计结果不准 | 确认聚合是全局的，不是采样 |

---

## 11. 本章小结

- Ray Data 流水线：读 → map_batches → filter → 聚合 → 写
- 去重/去污这类全局操作，最好拆成独立作业 + 外部索引
- token 统计用真实 tokenizer
- 注意并行度、batch 大小、数据倾斜和 GPU 资源声明

下一章：[Ray Train](04-ray-train.md)。
