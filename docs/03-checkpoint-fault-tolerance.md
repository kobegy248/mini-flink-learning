# 03 Checkpoint：流任务失败后为什么还能继续

流任务和批任务最大的区别之一是：流任务可能运行很久。

如果一个任务已经运行了 3 天，中间维护了很多用户状态，第四天程序崩了，我们不能简单地说“重新从头跑一遍”。

这就是 Checkpoint 要解决的问题：

> 定期保存状态快照，失败后从最近一次快照恢复。

## 1. Mini Flink 怎么模拟 Checkpoint？

```python
env = StreamExecutionEnvironment()

stream = env.from_collection(["a", "a"]).key_by(lambda value: value).count()
print(stream.execute_and_collect())

snapshot = env.snapshot()
env.state_backend.clear()
env.restore(snapshot)
```

`snapshot()` 会复制当前 `StateBackend` 里的字典。

`restore(snapshot)` 会把状态恢复回来。

## 2. 真实 Flink 更复杂在哪里？

真实 Flink 的 checkpoint 不只是复制一个字典。它需要处理：

- 多个并行 Task 的状态。
- Source 的消费位置，例如 Kafka offset。
- Checkpoint barrier 在数据流里的对齐。
- Sink 的 exactly-once 提交协议。
- 状态很大时的增量 checkpoint。

Mini Flink 先故意不做这些，因为初学阶段最重要的是看懂一件事：

> 容错不是魔法，而是“状态快照 + 输入位置 + 恢复后继续处理”。

## 3. 本章掌握标准

你应该能说清：

- 为什么流任务比批任务更依赖 checkpoint。
- StateBackend 保存了什么。
- snapshot 和 restore 各自做什么。
- Mini Flink 和真实 Flink 的 checkpoint 差距在哪里。
