# 05 Keyed State：为什么流任务必须记住过去

`map` 和 `filter` 只看当前事件就够了：

```text
输入 3 -> map(value * 10) -> 输出 30
```

但很多真实问题不是这样。比如：

> 每个用户到目前为止下了多少单？

当一条新订单到来时，程序必须知道这个用户之前已经下过多少单。这就是 State 的意义。

## 1. 没有 State 会怎样？

如果 Operator 没有记忆，它只能处理当前事件：

```python
def count(value):
    return 1
```

这样每条事件都会输出 `1`，永远回答不了“累计到现在是多少”。

## 2. 为什么先 KeyBy？

状态不能混在一起。用户 `a` 的状态不能影响用户 `b`。

```text
a, b, a, a, b
```

`key_by(lambda value: value)` 后，Mini Flink 会按 key 保存状态：

```text
key=a -> count=1 -> count=2 -> count=3
key=b -> count=1 -> count=2
```

## 3. Mini Flink 怎么做？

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

内部可以理解成：

```text
StateBackend["keyed_count"]["a"] = 3
StateBackend["keyed_count"]["b"] = 2
```

## 4. 真实 Flink 更复杂在哪里？

真实 Flink 的 keyed state 会考虑：

- key 被分到哪个并行子任务。
- 状态放在内存还是 RocksDB。
- 状态如何做 checkpoint。
- job 调整并行度后状态如何重新分配。
- 状态太大时如何清理，例如 TTL。

Mini Flink 只用一个 Python 字典保存状态，是为了让你先看清核心思想：

> State 是流任务的记忆，KeyBy 决定这份记忆按什么维度隔离。

## 5. 可视化

[visualizations/05-keyed-state.html](visualizations/05-keyed-state.html)

## 6. 本章掌握标准

你应该能说清：

- 为什么无状态 Operator 只能看当前事件。
- 为什么 keyed state 必须先 `key_by`。
- `StateBackend` 在 Mini Flink 中保存了什么。
- 状态为什么是 checkpoint 和容错的基础。
