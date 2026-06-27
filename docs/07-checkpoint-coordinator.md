# 07 Checkpoint Coordinator：谁来决定什么时候保存状态

上一章我们知道 State 很重要，但新的问题来了：

> 谁来决定什么时候给状态拍快照？

真实 Flink 里有 Checkpoint Coordinator。它会周期性发起 checkpoint，让所有 Source、Operator、Sink 一起保存一致的进度。

## 1. 朴素方案：每个 Operator 自己保存

如果每个 Operator 想什么时候保存就什么时候保存，会出现不一致。

```text
Source 已经处理到第 100 条
Operator 状态只保存到第 80 条
Sink 已经输出到第 95 条
```

失败恢复时，到底从哪里继续？这会变得很混乱。

## 2. Mini Flink 怎么模拟？

Mini Flink 用 `checkpoint()` 表示一次由环境发起的 checkpoint：

```python
checkpoint_id = env.checkpoint()
env.restore_checkpoint(checkpoint_id)
```

内部会把当前 `StateBackend` 的快照放入 `CheckpointStore`。

## 3. Checkpoint 保存了什么？

当前 Mini Flink 主要保存 keyed state：

```text
keyed_count:
  a -> 2
  b -> 1
```

真实 Flink 还会保存：

- Source offset。
- Operator state。
- Keyed state。
- Sink transaction 信息。

## 4. 可视化

[visualizations/07-checkpoint.html](visualizations/07-checkpoint.html)

## 5. 本章掌握标准

你应该能说清：

- 为什么 checkpoint 不能让每个 Operator 各存各的。
- Checkpoint Coordinator 解决什么一致性问题。
- Mini Flink 的 `checkpoint()` 和 `restore_checkpoint()` 做了什么。
- 真实 Flink 为什么还要处理 Source 和 Sink。
