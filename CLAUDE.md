# Mini Flink Learning 协作准则

这个项目是一个中文学习项目：用 Python 3.10 从零实现 Mini Flink，帮助初学者理解 Apache Flink 的核心设计思想。

## 文档风格

- 内容默认使用中文。
- 每章都要先讲“没有这个设计会怎样”，再讲朴素方案的问题、Flink 的设计选择、收益和代价。
- 不要只模仿 Flink API，要体现思考过程。
- 示例代码必须能直接运行，并给出明确预期输出。
- 涉及数据流、key 分流、状态变化、watermark 推进、window 触发、checkpoint 恢复时，优先考虑 HTML 可视化。
- HTML 可视化放在 `docs/visualizations/` 下，直接浏览器打开即可。

## 当前架构

- `StreamExecutionEnvironment` 是入口，负责创建 Source DataStream，并持有 `StateBackend`。
- `DataStream` 记录 source、parent 和 operator，`map` / `filter` / `flat_map` 不立即计算，而是返回新的 DataStream。
- `execute_and_collect()` 在本地顺序执行整条流，用来学习 Operator 链如何处理事件。
- `execute_to_sink()` 用 `CollectSink` 演示事务型 Sink 提交。
- `key_by()` 返回 `KeyedStream`，后续 keyed operator 可以按 key 保存状态。
- `StateBackend` 用字典模拟 Flink keyed state，并提供 `snapshot()` / `restore()` 学习 checkpoint。
- `CheckpointStore` 保存由 `StreamExecutionEnvironment.checkpoint()` 发起的快照，`restore_checkpoint()` 用于恢复。
- `CollectSink` 用事务 id 模拟 exactly-once sink：同一事务只提交一次，失败时 abort pending 输出。
- `assign_timestamps()` 把普通 value 包装成 `Event(value, timestamp)`。
- `with_watermarks()` 会推进 watermark、记录 watermark 历史，并记录事件时间落后于当前 watermark 的迟到事件。
- `tumbling_window(size)` 按事件时间切窗口，`tumbling_window_with_watermark(size)` 演示 watermark 触发窗口输出。

## 常用命令

```bash
.venv/Scripts/python.exe -m pytest tests -q
.venv/Scripts/python.exe -m pytest tests/test_datastream.py -q
```

## 实现原则

- 保持代码小而清楚，优先服务学习。
- 不引入真实 Flink 的复杂分布式组件名词，除非文档解释它为什么存在。
- 每加入一个概念，都要能在测试里观察到行为。
- 当前 Mini Flink 是单进程教学模型，文档必须说明它和真实 Flink 的差距。
