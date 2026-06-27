# 08 Fault Tolerance：失败后如何从 checkpoint 恢复

流任务失败时，最重要的不是“程序重新启动”，而是：

> 状态和输入进度能不能回到同一个时间点。

## 1. 没有恢复会怎样？

假设 `a` 已经累计到 2：

```text
a -> 1
a -> 2
```

如果程序失败后状态丢了，再来一条 `a`，结果会变成：

```text
a -> 1
```

这就错了，因为历史被忘掉了。

## 2. Mini Flink 的恢复流程

```python
stream.execute_and_collect()
checkpoint_id = env.checkpoint()

env.state_backend.clear()
env.restore_checkpoint(checkpoint_id)
```

恢复后，`StateBackend` 会重新拥有 checkpoint 时保存的状态。

## 3. 真实 Flink 的恢复流程

真实 Flink 恢复时会做更多事情：

- 重启失败的 Task。
- 从 checkpoint 恢复 state。
- Source 从保存的 offset 继续读。
- Sink 根据事务状态决定提交或回滚。

Mini Flink 当前只恢复 state，但学习重点已经出现了：

> 容错不是重新开始，而是从一致的快照继续。

## 4. 可视化

[visualizations/08-recovery.html](visualizations/08-recovery.html)

## 5. 本章掌握标准

你应该能说清：

- 为什么流任务失败后不能简单清空状态。
- checkpoint 在恢复中扮演什么角色。
- Source offset 和 Sink transaction 为什么也必须纳入真实 checkpoint。
