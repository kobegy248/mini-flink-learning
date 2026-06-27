from mini_flink import CollectSink
from mini_flink import Event
from mini_flink import StreamExecutionEnvironment
from mini_flink import WindowResult


def test_map_filter_and_flat_map_execute_in_order():
    env = StreamExecutionEnvironment()

    result = (
        env.from_collection([1, 2, 3])
        .flat_map(lambda value: [value, value * 10])
        .filter(lambda value: value >= 10)
        .map(lambda value: value + 1)
        .execute_and_collect()
    )

    assert result == [11, 21, 31]


def test_transformations_record_lineage_without_running_immediately():
    env = StreamExecutionEnvironment()
    calls = []

    stream = env.from_collection([1, 2, 3]).map(
        lambda value: calls.append(value) or value * 2
    )

    assert calls == []
    assert stream.lineage() == ["source", "map"]
    assert stream.execute_and_collect() == [2, 4, 6]
    assert calls == [1, 2, 3]


def test_keyed_count_keeps_state_per_key():
    env = StreamExecutionEnvironment()

    result = (
        env.from_collection(["a", "b", "a", "a", "b"])
        .key_by(lambda value: value)
        .count()
        .execute_and_collect()
    )

    assert result == [("a", 1), ("b", 1), ("a", 2), ("a", 3), ("b", 2)]


def test_keyed_reduce_keeps_running_value_per_key():
    env = StreamExecutionEnvironment()

    result = (
        env.from_collection([("a", 1), ("a", 2), ("b", 10), ("a", 3)])
        .key_by(lambda item: item[0])
        .reduce(lambda left, right: (left[0], left[1] + right[1]))
        .execute_and_collect()
    )

    assert result == [
        ("a", ("a", 1)),
        ("a", ("a", 3)),
        ("b", ("b", 10)),
        ("a", ("a", 6)),
    ]


def test_event_time_and_watermark_are_recorded_in_state_backend():
    env = StreamExecutionEnvironment()

    result = (
        env.from_collection(
            [
                {"value": "a", "timestamp": 3},
                {"value": "b", "timestamp": 8},
            ]
        )
        .assign_timestamps(lambda row: row["timestamp"])
        .with_watermarks(max_out_of_orderness=2)
        .execute_and_collect()
    )

    assert result == [
        Event(value={"value": "a", "timestamp": 3}, timestamp=3),
        Event(value={"value": "b", "timestamp": 8}, timestamp=8),
    ]
    assert env.current_watermark() == 6
    assert env.watermark_history() == [1, 6]


def test_watermark_records_late_events_when_event_time_falls_behind():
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

    assert [event.value["value"] for event in result] == [
        "on-time-1",
        "on-time-2",
        "late",
    ]
    assert env.watermark_history() == [8, 13, 13]
    assert env.current_watermark() == 13
    assert env.late_events() == [
        Event(value={"value": "late", "timestamp": 11}, timestamp=11)
    ]


def test_tumbling_window_sum_groups_by_key_and_event_time():
    env = StreamExecutionEnvironment()
    events = [
        {"user": "u1", "amount": 10, "timestamp": 1},
        {"user": "u1", "amount": 5, "timestamp": 4},
        {"user": "u2", "amount": 3, "timestamp": 5},
        {"user": "u1", "amount": 7, "timestamp": 11},
    ]

    result = (
        env.from_collection(events)
        .assign_timestamps(lambda row: row["timestamp"])
        .key_by(lambda row: row["user"])
        .tumbling_window(size=10)
        .sum(lambda row: row["amount"])
        .execute_and_collect()
    )

    assert result == [
        WindowResult(key="u1", start=0, end=10, value=15),
        WindowResult(key="u2", start=0, end=10, value=3),
        WindowResult(key="u1", start=10, end=20, value=7),
    ]


def test_state_backend_snapshot_and_restore():
    env = StreamExecutionEnvironment()

    stream = env.from_collection(["a", "a"]).key_by(lambda value: value).count()
    assert stream.execute_and_collect() == [("a", 1), ("a", 2)]

    snapshot = env.snapshot()
    namespace = next(iter(snapshot))

    env.state_backend.clear()
    assert env.state_backend.get(namespace, "a") is None

    env.restore(snapshot)
    assert env.state_backend.get(namespace, "a") == 2


def test_environment_checkpoint_store_restores_latest_state():
    env = StreamExecutionEnvironment()
    stream = env.from_collection(["a", "b", "a"]).key_by(lambda value: value).count()

    assert stream.execute_and_collect() == [("a", 1), ("b", 1), ("a", 2)]
    checkpoint_id = env.checkpoint()

    env.state_backend.clear()
    assert env.state_backend.namespaces() == []

    env.restore_checkpoint(checkpoint_id)
    assert env.state_backend.get("keyed_count", "a") == 2
    assert env.state_backend.get("keyed_count", "b") == 1


def test_watermark_window_emits_ready_windows_before_end_of_stream():
    env = StreamExecutionEnvironment()
    events = [
        {"user": "u1", "amount": 10, "timestamp": 1},
        {"user": "u1", "amount": 5, "timestamp": 4},
        {"user": "u1", "amount": 7, "timestamp": 12},
        {"user": "u1", "amount": 3, "timestamp": 21},
    ]

    result = (
        env.from_collection(events)
        .assign_timestamps(lambda row: row["timestamp"])
        .with_watermarks(max_out_of_orderness=0)
        .key_by(lambda row: row["user"])
        .tumbling_window_with_watermark(size=10)
        .sum(lambda row: row["amount"])
        .execute_and_collect()
    )

    assert result == [
        WindowResult(key="u1", start=0, end=10, value=15),
        WindowResult(key="u1", start=10, end=20, value=7),
        WindowResult(key="u1", start=20, end=30, value=3),
    ]


def test_collect_sink_commits_each_transaction_once():
    env = StreamExecutionEnvironment()
    sink = CollectSink()
    stream = env.from_collection([1, 2, 3]).map(lambda value: value * 10)

    stream.execute_to_sink(sink, transaction_id=100)
    stream.execute_to_sink(sink, transaction_id=100)
    stream.execute_to_sink(sink, transaction_id=101)

    assert sink.values() == [10, 20, 30, 10, 20, 30]


def test_collect_sink_aborts_failed_transaction():
    env = StreamExecutionEnvironment()
    sink = CollectSink()

    def fail_on_two(value):
        if value == 2:
            raise RuntimeError("boom")
        return value

    stream = env.from_collection([1, 2, 3]).map(fail_on_two)

    try:
        stream.execute_to_sink(sink, transaction_id=1)
    except RuntimeError:
        pass

    assert sink.values() == []
