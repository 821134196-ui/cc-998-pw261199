# 小内存两路无序输入的多重集合交集算子

在严格的内存预算下，对两路**无序、可能高度重复、可能一侧提前结束或为空**的输入流，
计算多重集合交集（SQL `INTERSECT ALL` 语义）：

```
result_count(k) = min(count_left(k), count_right(k))
```

纯 Python 标准库实现，无第三方依赖。

## 运行方式

```bash
# 单元 + 资源测试（21 个）
python3 -m unittest discover -s tests -v

# 实验：倾斜 / 短流 / 空流 / 不相交 场景下的内存与磁盘开销
python3 experiments/benchmark.py
# 产出 experiments/results.md、results.json、两张 SVG 图
```

## 架构

```
输入流 L ─┐
         ├─ 轮询读取 → 按 hash(key) mod fanout 共同分区
输入流 R ─┘                │
            ┌─────────────┴─────────────┐
       resident 桶                    spilled 桶
       双侧 Counter 压缩重复键          每侧一个 run 文件（pickle 聚合项）
       超预算 → 选 victim 落盘           一次落盘永久落盘，后续记录 append
            └─────────────┬─────────────┘
              一侧结束后：resident 先 flush，spilled 桶再 replay
              replay 装不下 → 递归重分区 → 仍不行 → 外部 k 路归并排序
```

### 关键设计决策

1. **重复键压缩**。每个 resident 桶只保存两个 `Counter`，热键重复百万次也只占
   O(distinct keys) 内存，而不是 O(n)。
2. **哪些桶落盘**。resident 估算字节（含 1.25 安全系数）超过预算时触发 relief：
   - `largest`（默认）：驱逐最大的 resident 桶，倾斜数据下用最少的 spill 事件回收最多内存；
   - `round_robin`：轮转驱逐，均匀数据下磁盘写入更分散。
   实验中倾斜负载下两者落盘量接近，`largest` 略优（见 `results.md`）。
3. **落盘不可变**。桶一旦 spill 就保持 spilled：后续记录直接 append 到 run 文件，
   同一桶再次成为 victim 时与旧 run **合并重写**而非截断（截断会静默丢失历史聚合）。
4. **两条产出路径互斥**。resident 桶在 probe 阶段永不驱逐，因此一个键要么由
   resident flush 产出，要么由 spilled 桶 replay 产出，从根上杜绝双重计数。
5. **何时吐出第一个结果**。短流结束、输入阶段完成后，**先 flush resident 桶再 replay
   磁盘**，所以首个结果不需要等待任何 run 文件回读；`stats.first_result_at_records`
   记录第一个结果对应的累计输入位置。
6. **replay 双侧都要聚合**。probe 侧 append 的是逐记录 `(key,1)`，同一 key 有多条；
   若直接遍历会用 build 计数重复消费，必须先聚合成 Counter 再取 `min`。
7. **递归重分区 + 外部排序兜底**。单个桶装不下时按新 fanout 重分区递归；深度耗尽
   （如全部记录只有一个 key、无法再切分）则对两侧分别做有界内存的 chunk 排序 +
   `heapq.merge` 归并，再有序 merge-join。
8. **取消与清理**。每次运行在私有临时目录工作；`cancel_event`（如 `threading.Event`）
   置位、消费者 `close()` 生成器、或输入抛异常，都会在异常传播前 `rmtree` 整个目录。

### 内存预算语义

`memory_budget` 约束的是**算子工作内存的估算值**（Counter 槽位 + 键序列化大小 +
安全系数），不包含调用方传入的输入对象本身和消费者持有的输出。`tracemalloc` 实测峰值
受 pickle 缓冲、生成器栈帧等影响，会高于预算但保持在同一数量级（测试断言 < 4×）。

## 实验结论摘要（60k 记录/流，详见 experiments/results.md）

| 场景 | 现象 |
|---|---|
| 热键倾斜（90% 同键） | 大预算下 0 spill、resident 仅 ~29 KiB——Counter 压缩使倾斜几乎免费；4 KiB 预算也只需 15 次 spill |
| 均匀高基数 | 小预算下全部 16 桶落盘（~8.9 MiB），预算升到 2 MiB 时仅 8 桶 spill，内存与磁盘此消彼长 |
| 短流（200 vs 60k） | 短侧结束后 resident flush 即可产出全部 190 条结果，大预算下完全不落盘 |
| 空流 / 双空 | 零 spill、零输出，首个结果标记为 `None` |
| 真正不相交 | 落盘量与均匀场景相当，但输出为 0，replay 白做功——这是无统计信息时的固有代价 |

## 取消语义示例

```python
import threading
from external_intersection import ExternalIntersection, IntersectionCancelled

event = threading.Event()
op = ExternalIntersection(memory_budget=64 * 1024, cancel_event=event)
# event.set() 后下一个检查点抛 IntersectionCancelled，临时目录已删除
```

测试 `tests/test_operator.py` 覆盖：事件取消、生成器 `close()`、replay 阶段取消、
输入异常四种路径，均断言工作目录被清空。
