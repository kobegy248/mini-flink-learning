# 01 DataStream 基础：为什么 Flink 从“流”开始

学习 Spark 时，我们从 RDD 开始，因为 Spark 的核心问题是：如何描述一批数据上的计算。

学习 Flink 时，我们要从 DataStream 开始，因为 Flink 的核心问题变了：

> 数据不是一次性给完，而是一条一条不断到来。

## 1. 如果不用 DataStream，会怎样？

最朴素的写法是：

```python
for value in values:
    print(value * 2)
```

这个写法能处理一个列表，但它没有回答流处理最重要的问题：

- 数据源从哪里来？
- 数据要经过哪些 Operator？
- 每个 Operator 是否需要状态？
- 如果程序运行一半失败，状态怎么恢复？
- 如果事件乱序到达，窗口什么时候结束？

所以 Flink 不会只让你写一个普通 `for` 循环，而是让你构建一条 DataStream pipeline。

## 2. Mini Flink 的第一步

```python
from mini_flink import StreamExecutionEnvironment

env = StreamExecutionEnvironment()
stream = env.from_collection([1, 2, 3])

print(stream.execute_and_collect())
```

预期输出：

```text
[1, 2, 3]
```

`StreamExecutionEnvironment` 是入口，`from_collection` 创建一个 Source DataStream。

## 3. DataStream 记录了什么？

当前 Mini Flink 的 `DataStream` 记录四类信息：

- `environment`：这条流属于哪个执行环境。
- `_source`：如果是 Source，就保存原始数据。
- `_parent`：如果是派生流，就记录上游 DataStream。
- `_operator`：如果是派生流，就记录如何处理上游事件。

这和 Spark RDD 有一点像：Transformation 不急着算，而是先记录计算关系。

但两者的重点不同：

| Spark RDD | Flink DataStream |
| --- | --- |
| 面向一批有限数据 | 面向不断到来的事件 |
| Action 触发一次计算 | Job 长期运行，事件持续穿过 Operator |
| Lineage 主要服务批处理重算 | State + Checkpoint 服务长期流任务恢复 |

## 4. 本章掌握标准

学完这一章，你应该能说清：

- 为什么 Flink 的入口叫 StreamExecutionEnvironment。
- 为什么 DataStream 不是一个普通列表。
- 为什么流处理要关心 Source、Operator、State 和 Checkpoint。
