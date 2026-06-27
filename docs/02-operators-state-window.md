# 02 Operator、State 和 Window：流处理为什么比 map/filter 更复杂

`map` 和 `filter` 是最容易理解的 Operator：

```python
result = (
    env.from_collection([1, 2, 3, 4])
    .map(lambda value: value * 10)
    .filter(lambda value: value > 20)
    .execute_and_collect()
)
```

它们逐条处理事件，不需要记住历史。

## 1. 为什么需要 KeyBy？

如果你想统计每个用户出现了几次，不能只看当前这一条事件。

```text
a, b, a, a, b
```

当第三个事件 `a` 到来时，程序必须记得：`a` 之前已经出现过一次。

这就是 keyed state 的入口：

```python
result = (
    env.from_collection(["a", "b", "a", "a", "b"])
    .key_by(lambda value: value)
    .count()
    .execute_and_collect()
)
```

预期输出：

```text
[("a", 1), ("b", 1), ("a", 2), ("a", 3), ("b", 2)]
```

## 2. State 解决了什么？

没有 State，Operator 只能回答：

> 当前这条事件是什么？

有了 State，Operator 才能回答：

> 当前这条事件到来以后，这个 key 的累计结果是什么？

Mini Flink 用 `StateBackend` 的字典模拟 Flink 的 keyed state。真实 Flink 会把状态交给更复杂的 StateBackend，例如 RocksDB，并通过 checkpoint 做容错。

## 3. 为什么需要 Event Time 和 Window？

很多流计算不是问“到目前为止一共多少”，而是问：

> 每 10 秒，每个用户的成交金额是多少？

这就需要 Event Time 和 Window。

```python
result = (
    env.from_collection(events)
    .assign_timestamps(lambda row: row["timestamp"])
    .key_by(lambda row: row["user"])
    .tumbling_window(size=10)
    .sum(lambda row: row["amount"])
    .execute_and_collect()
)
```

Mini Flink 会把 timestamp 为 `1`、`4` 的事件放入 `[0, 10)` 窗口，把 timestamp 为 `11` 的事件放入 `[10, 20)` 窗口。

## 4. 本章掌握标准

你应该能说清：

- `map` / `filter` 为什么不需要状态。
- `key_by` 为什么是 keyed state 的前提。
- window 为什么必须依赖时间。
- Mini Flink 的窗口实现简化了什么：它本地收集数据后输出窗口结果，还没有实现真实 Flink 的 watermark 触发和迟到数据处理。
