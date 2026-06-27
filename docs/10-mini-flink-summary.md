# 10 总结：Mini Flink 的完整心智模型

到这里，Mini Flink 已经覆盖 Flink 最核心的一条学习线：

```text
Source
  -> DataStream
  -> Operator
  -> KeyBy
  -> State
  -> Event Time
  -> Watermark
  -> Window
  -> Checkpoint
  -> Recovery
  -> Sink
```

## 1. Flink 和 Spark 的根本差异

| Spark | Flink |
| --- | --- |
| 核心是批处理 DAG | 核心是长期运行的数据流 |
| RDD/DataFrame 描述一批数据 | DataStream 描述持续到来的事件 |
| 容错主要靠 lineage 重算 | 容错主要靠 checkpoint 恢复状态 |
| Shuffle 是昂贵边界 | KeyBy 后的 keyed state 是核心 |
| SQL 和批处理优化很重要 | 时间、状态、窗口、checkpoint 很重要 |

## 2. Mini Flink 已实现什么？

- DataStream pipeline。
- `map`、`filter`、`flat_map`。
- `key_by`。
- keyed `count` 和 `reduce`。
- Event Time 和 Watermark。
- 迟到事件记录。
- Tumbling Window。
- Watermark 触发窗口输出。
- StateBackend。
- CheckpointStore。
- checkpoint / restore。
- 事务型 CollectSink。

## 3. Mini Flink 没实现什么？

它仍然是教学模型，没有实现：

- 分布式 JobManager / TaskManager。
- 网络 shuffle。
- Kafka source offset。
- RocksDB state backend。
- checkpoint barrier 对齐。
- allowed lateness 和 side output。
- 保存点 savepoint。
- Flink SQL 和 Table API。

这些可以作为后续扩展阶段。

## 4. 本项目最重要的学习结论

Flink 的设计可以这样理解：

> DataStream 描述事件如何流动，Operator 描述事件如何变化，KeyBy 决定状态按什么维度隔离，Watermark 描述事件时间进度，Window 把无限流切成有限计算，Checkpoint 让长期运行的状态可以恢复，Sink 负责把结果可靠地提交到外部世界。

如果你能把这句话拆开讲清楚，就已经抓住了 Flink 的主干。
