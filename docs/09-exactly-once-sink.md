# 09 Exactly Once Sink：为什么结果不能重复写

状态恢复只解决了一半问题。另一半问题是 Sink。

如果程序已经把结果写到外部系统，然后在 checkpoint 完成前失败，恢复后可能会再次写同一批结果。

这会造成重复输出。

## 1. 朴素 Sink 的问题

```text
处理 1 -> 写出 10
处理 2 -> 写出 20
程序失败
恢复后重新处理 1, 2
再次写出 10, 20
```

最终外部系统看到：

```text
10, 20, 10, 20
```

## 2. 事务型 Sink 的思路

真实 Flink 的 exactly-once sink 通常依赖事务：

```text
begin transaction
write records
checkpoint success
commit transaction
```

如果失败，就 abort 未完成事务。

## 3. Mini Flink 的 CollectSink

Mini Flink 提供 `CollectSink` 学习事务提交：

```python
sink = CollectSink()

stream.execute_to_sink(sink, transaction_id=100)
stream.execute_to_sink(sink, transaction_id=100)

print(sink.values())
```

同一个 transaction id 只会提交一次，因此第二次不会重复写入。

## 4. 真实 Flink 更复杂在哪里？

真实 exactly-once 需要 Source、State、Sink 一起配合：

- Source 要能从 checkpoint offset 继续读。
- State 要恢复到 checkpoint 时刻。
- Sink 要能提交或回滚事务。
- 外部系统本身要支持幂等或事务。

Mini Flink 只用内存 Sink 模拟这个协议，但足够看清关键思想：

> exactly-once 不是“代码绝不执行两次”，而是“结果对外表现得像只生效一次”。

## 5. 可视化

[visualizations/09-exactly-once.html](visualizations/09-exactly-once.html)

## 6. 本章掌握标准

你应该能说清：

- 为什么失败恢复可能导致重复输出。
- 事务型 Sink 的 begin、write、commit、abort 各自做什么。
- exactly-once 为什么需要 Source、State、Sink 一起保证。
