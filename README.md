# mini-flink-learning

用 Python 从零实现一个 Mini Flink，目标不是替代 Apache Flink，而是通过亲手实现 DataStream、Operator、KeyBy、State、Event Time、Watermark、Window、Checkpoint 和故障恢复，理解 Flink 为什么适合做流处理。

如果说 Spark 的学习主线是“批处理、RDD、DAG 和 Shuffle”，那么 Flink 的学习主线就是：

```text
无限数据流 -> 逐条处理 -> 按 key 分流 -> 保存状态 -> 处理事件时间 -> 窗口聚合 -> checkpoint 容错
```

## 当前进度

第一版已经实现一条可运行的 Mini Flink 主线：

| 阶段 | 主题 | 当前支持 |
| --- | --- | --- |
| 01 | DataStream 基础 | `StreamExecutionEnvironment.from_collection()`、`execute_and_collect()` |
| 02 | Source / Sink | 集合 Source、收集型 Sink |
| 03 | Operator | `map`、`filter`、`flat_map` |
| 04 | KeyBy | `key_by()` 把事件按 key 分流 |
| 05 | State | `count()`、`reduce()` 保存 keyed state |
| 06 | Event Time | `assign_timestamps()` 给事件绑定事件时间 |
| 07 | Watermark | `with_watermarks()` 记录水位线历史并识别迟到事件 |
| 08 | Window | `tumbling_window(...)` 和 `tumbling_window_with_watermark(...)` 做滚动窗口聚合 |
| 09 | Checkpoint | `checkpoint()` / `restore_checkpoint()` 保存和恢复状态快照 |
| 10 | Fault Tolerance | `CollectSink` 演示事务提交和 exactly-once sink 思想 |

## 快速开始

运行全部测试：

```bash
.venv/Scripts/python.exe -m pytest tests -q
```

如果还没有虚拟环境，可以使用本机 Python 3.10 创建：

```bash
C:/Users/gaoyu/AppData/Local/Programs/Python/Python310/python.exe -m venv .venv
.venv/Scripts/python.exe -m pip install pytest
```

## 快速体验 DataStream

```python
from mini_flink import StreamExecutionEnvironment

env = StreamExecutionEnvironment()

result = (
    env.from_collection([1, 2, 3, 4])
    .map(lambda value: value * 10)
    .filter(lambda value: value > 20)
    .execute_and_collect()
)

print(result)
```

预期输出：

```text
[30, 40]
```

这和 Spark 的 RDD 很像，但关键差别是：Flink 的心智模型不是“等 Action 来拉取一批结果”，而是“事件不断流入，每个 Operator 逐条处理事件”。

## 快速体验 Keyed State

```python
from mini_flink import StreamExecutionEnvironment

env = StreamExecutionEnvironment()

result = (
    env.from_collection(["a", "b", "a", "a", "b"])
    .key_by(lambda value: value)
    .count()
    .execute_and_collect()
)

print(result)
```

预期输出：

```text
[("a", 1), ("b", 1), ("a", 2), ("a", 3), ("b", 2)]
```

这里的重点是 State：Flink 处理的是一条条事件，如果不保存每个 key 的历史状态，就无法回答“到目前为止每个 key 出现了几次”。

## 快速体验窗口

```python
from mini_flink import StreamExecutionEnvironment

env = StreamExecutionEnvironment()

events = [
    {"user": "u1", "amount": 10, "timestamp": 1},
    {"user": "u1", "amount": 5, "timestamp": 4},
    {"user": "u1", "amount": 7, "timestamp": 11},
]

result = (
    env.from_collection(events)
    .assign_timestamps(lambda row: row["timestamp"])
    .key_by(lambda row: row["user"])
    .tumbling_window(size=10)
    .sum(lambda row: row["amount"])
    .execute_and_collect()
)

print(result)
```

预期输出：

```text
[WindowResult(key="u1", start=0, end=10, value=15), WindowResult(key="u1", start=10, end=20, value=7)]
```

## 项目结构

```text
mini_flink/
  environment.py   # StreamExecutionEnvironment
  datastream.py    # DataStream、KeyedStream、WindowedStream
  event.py         # Event、WindowResult
  state.py         # StateBackend 和 checkpoint 快照
  sink.py          # 事务型 CollectSink

tests/             # 行为测试
docs/              # 中文学习文档
docs/visualizations/
                   # 后续放 HTML 可视化
```

## 文档与可视化

- [01 DataStream 基础](docs/01-datastream-basics.md)
- [02 Operator、State 和 Window](docs/02-operators-state-window.md)
- [03 Checkpoint 和故障恢复](docs/03-checkpoint-fault-tolerance.md)
- [04 Event Time 和 Watermark](docs/04-event-time-watermark.md)
- [05 Keyed State](docs/05-keyed-state.md)
- [06 Window Trigger](docs/06-window-trigger.md)
- [07 Checkpoint Coordinator](docs/07-checkpoint-coordinator.md)
- [08 Fault Tolerance Recovery](docs/08-fault-tolerance-recovery.md)
- [09 Exactly Once Sink](docs/09-exactly-once-sink.md)
- [10 Mini Flink 总结](docs/10-mini-flink-summary.md)
- [Watermark HTML 可视化](docs/visualizations/04-watermark.html)
- [Keyed State HTML 可视化](docs/visualizations/05-keyed-state.html)
- [Window Trigger HTML 可视化](docs/visualizations/06-window-trigger.html)
- [Checkpoint HTML 可视化](docs/visualizations/07-checkpoint.html)
- [Recovery HTML 可视化](docs/visualizations/08-recovery.html)
- [Exactly Once HTML 可视化](docs/visualizations/09-exactly-once.html)

## 和真实 Flink 的关系

Mini Flink 故意做了很多简化：

- 本地单进程执行，不启动 JobManager / TaskManager。
- Source 只支持 Python 集合，不接 Kafka、文件或 Socket。
- Watermark 会记录推进历史和迟到事件，但还不实现 allowed lateness、side output 和迟到数据清理。
- Window 聚合在本地内存完成，不做增量状态优化。
- Checkpoint 只保存 Python 字典快照，不实现 barrier 对齐和分布式快照。
- CollectSink 只演示事务提交思想，不连接真实外部系统。

这些简化是为了先抓住 Flink 的核心思想：**流处理不是一次性算完一批数据，而是让事件不断穿过 Operator，并用 State、Time、Window 和 Checkpoint 管理长期运行中的正确性。**
