# 04 Event Time 和 Watermark：为什么流处理不能只看处理时间

如果数据永远按真实发生顺序到达，流处理会简单很多：

```text
事件时间 1 -> 事件时间 2 -> 事件时间 3 -> 事件时间 4
```

但真实系统里，事件经常乱序：

```text
事件时间 10 -> 事件时间 15 -> 事件时间 11
```

第三条事件明明发生在 `11`，却比 `15` 晚到。这个时候，如果程序只看“我什么时候收到它”，窗口结果就会变得不稳定。

## 1. 朴素方案：按收到时间算

最朴素的方案是：事件来了就算，机器什么时候收到就按什么时候处理。

这个方案的问题是：

- 用户手机断网后补发数据，会被算到错误的时间段。
- Kafka 或网络抖动会改变事件到达顺序。
- 同一批事件重放一次，结果可能不一样。

所以 Flink 区分两个时间：

| 时间 | 含义 |
| --- | --- |
| Processing Time | 程序实际收到事件的机器时间 |
| Event Time | 事件真实发生的业务时间 |

流计算里更常用的是 Event Time，因为它更接近业务事实。

## 2. Watermark 解决什么问题？

有了 Event Time 以后，又出现一个新问题：

> 我怎么知道某个时间窗口的数据差不多到齐了？

Watermark 可以理解成一句承诺：

> 当前 watermark 已经推进到 T，我认为事件时间小于 T 的数据基本都到了。

Mini Flink 用这个公式模拟 watermark：

```text
watermark = 当前见过的最大事件时间 - 允许乱序时间
```

比如允许乱序时间是 `2`：

| 到达事件时间 | 当前最大事件时间 | watermark |
| --- | --- | --- |
| 10 | 10 | 8 |
| 15 | 15 | 13 |
| 11 | 15 | 13 |

当第三条事件时间 `11` 到来时，当前 watermark 已经是 `13`。因为 `11 < 13`，所以它就是迟到事件。

## 3. Mini Flink 怎么观察 Watermark？

```python
from mini_flink import StreamExecutionEnvironment

env = StreamExecutionEnvironment()

result = (
    env.from_collection(
        [
            {"value": "on-time-1", "timestamp": 10},
            {"value": "on-time-2", "timestamp": 15},
            {"value": "late", "timestamp": 11},
        ]
    )
    .assign_timestamps(lambda row: row["timestamp"])
    .with_watermarks(max_out_of_orderness=2)
    .execute_and_collect()
)

print(env.watermark_history())
print(env.late_events())
```

预期输出：

```text
[8, 13, 13]
[Event(value={"value": "late", "timestamp": 11}, timestamp=11)]
```

注意：当前 Mini Flink 只是记录迟到事件，并不会丢弃它。真实 Flink 可以配置 allowed lateness、side output 或丢弃迟到数据。

## 4. 和 Window 的关系

Window 需要 Watermark，是因为窗口不能永远等下去。

比如 `[0, 10)` 这个窗口，如果 watermark 已经超过 `10`，Flink 就可以认为这个窗口基本到齐，可以触发计算。

当前 Mini Flink 的窗口实现仍然是教学简化版：它会本地收集所有事件后输出窗口结果，还没有真正根据 watermark 逐步触发窗口。下一阶段可以继续把“watermark 触发窗口关闭”做出来。

## 5. 可视化

可以打开这个页面观察 watermark 推进：

[visualizations/04-watermark.html](visualizations/04-watermark.html)

## 6. 本章掌握标准

你应该能说清：

- Processing Time 和 Event Time 的区别。
- 为什么乱序事件会让窗口计算变难。
- Watermark 为什么是“时间进度”的声明。
- 为什么事件时间小于当前 watermark 的事件会被视为迟到。
