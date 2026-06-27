# 06 Window Trigger：窗口为什么要等 Watermark

窗口的目的，是把无限流切成有限片段。

比如每 10 秒统计一次成交金额：

```text
[0, 10)   -> 第一段
[10, 20)  -> 第二段
[20, 30)  -> 第三段
```

但窗口有一个难点：

> 程序什么时候可以认为某个窗口的数据已经差不多到齐？

## 1. 朴素方案：收到下一条就算

如果一看到时间 `12` 的事件，就立刻关闭 `[0, 10)`，看起来可以。

但如果之后又来了一个时间 `8` 的迟到事件呢？

```text
1, 4, 12, 8
```

这说明窗口不能只看当前事件，还要有一个“时间进度”的判断，这就是 watermark。

## 2. Watermark 触发窗口

在真实 Flink 里，窗口通常在 watermark 超过窗口结束时间时触发：

```text
window end <= watermark
```

比如窗口 `[0, 10)`，当 watermark 推进到 `10` 或更大时，这个窗口就可以输出。

## 3. Mini Flink 的实现

Mini Flink 提供教学版：

```python
result = (
    env.from_collection(events)
    .assign_timestamps(lambda row: row["timestamp"])
    .with_watermarks(max_out_of_orderness=0)
    .key_by(lambda row: row["user"])
    .tumbling_window_with_watermark(size=10)
    .sum(lambda row: row["amount"])
    .execute_and_collect()
)
```

`tumbling_window_with_watermark` 会在处理事件时观察当前 watermark。只要发现某个窗口的结束时间已经小于等于 watermark，就输出这个窗口。

## 4. 和上一版窗口的区别

| 方法 | 学习重点 |
| --- | --- |
| `tumbling_window(size)` | 先理解事件按时间分桶 |
| `tumbling_window_with_watermark(size)` | 理解窗口为什么要等 watermark 触发 |

## 5. 可视化

[visualizations/06-window-trigger.html](visualizations/06-window-trigger.html)

## 6. 本章掌握标准

你应该能说清：

- 为什么窗口是把无限流切成有限片段。
- 为什么窗口不能只靠事件到达顺序触发。
- watermark 和 window end 的关系。
- Mini Flink 的窗口触发和真实 Flink 还差哪些能力。
