from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from mini_flink.event import Event
from mini_flink.event import WindowResult
from mini_flink.sink import CollectSink

T = TypeVar("T")
U = TypeVar("U")
K = TypeVar("K")
V = TypeVar("V")


class DataStream(Generic[T]):
    """A tiny immutable stream pipeline for learning Flink's execution model."""

    def __init__(
        self,
        environment,
        source: tuple[T, ...] | None = None,
        parent: "DataStream[Any] | None" = None,
        operator: Callable[[Iterable[Any]], Iterable[T]] | None = None,
        operation: str = "operator",
    ) -> None:
        if source is None and parent is None:
            raise ValueError("DataStream needs either a source or a parent")
        if source is not None and parent is not None:
            raise ValueError("DataStream cannot have both source and parent")
        if parent is None and operator is not None:
            raise ValueError("Source DataStream cannot have an operator")
        if parent is not None and operator is None:
            raise ValueError("Derived DataStream needs an operator")

        self.environment = environment
        self._source = source
        self._parent = parent
        self._operator = operator
        self._operation = operation

    def map(self, function: Callable[[T], U]) -> "DataStream[U]":
        return DataStream(
            environment=self.environment,
            parent=self,
            operator=lambda values: (function(value) for value in values),
            operation="map",
        )

    def filter(self, function: Callable[[T], bool]) -> "DataStream[T]":
        return DataStream(
            environment=self.environment,
            parent=self,
            operator=lambda values: (value for value in values if function(value)),
            operation="filter",
        )

    def flat_map(self, function: Callable[[T], Iterable[U]]) -> "DataStream[U]":
        return DataStream(
            environment=self.environment,
            parent=self,
            operator=lambda values: (
                item for value in values for item in function(value)
            ),
            operation="flat_map",
        )

    def assign_timestamps(self, function: Callable[[T], int]) -> "DataStream[Event[T]]":
        return self.map(lambda value: Event(value=value, timestamp=function(value)))

    def with_watermarks(self, max_out_of_orderness: int = 0) -> "DataStream[Event[T]]":
        if max_out_of_orderness < 0:
            raise ValueError("max_out_of_orderness must be non-negative")

        def operator(values: Iterable[Event[T]]) -> Iterator[Event[T]]:
            backend = self.environment.state_backend
            max_timestamp: int | None = None
            for event in values:
                current_watermark = backend.get("watermarks", "current")
                if current_watermark is not None and event.timestamp < current_watermark:
                    late_events = list(backend.get("watermarks", "late_events", []))
                    late_events.append(event)
                    backend.set("watermarks", "late_events", late_events)

                max_timestamp = (
                    event.timestamp
                    if max_timestamp is None
                    else max(max_timestamp, event.timestamp)
                )
                watermark = max_timestamp - max_out_of_orderness
                history = list(backend.get("watermarks", "history", []))
                history.append(watermark)
                backend.set("watermarks", "current", watermark)
                backend.set("watermarks", "history", history)
                yield event

        return DataStream(
            environment=self.environment,
            parent=self,
            operator=operator,
            operation="watermark",
        )

    def key_by(self, key_selector: Callable[[T], K]) -> "KeyedStream[K, T]":
        return KeyedStream(self, key_selector)

    def execute_and_collect(self) -> list[T]:
        return list(self._execute())

    def execute_to_sink(self, sink: CollectSink[T], transaction_id: int = 1) -> None:
        sink.begin_transaction(transaction_id)
        try:
            for value in self._execute():
                sink.invoke(transaction_id, value)
        except Exception:
            sink.abort(transaction_id)
            raise
        sink.commit(transaction_id)

    def lineage(self) -> list[str]:
        if self._parent is None:
            return [self._operation]
        return [*self._parent.lineage(), self._operation]

    def _execute(self) -> Iterable[T]:
        if self._parent is None:
            if self._source is None:
                raise RuntimeError("Source DataStream has no source data")
            return self._source

        if self._operator is None:
            raise RuntimeError("Derived DataStream has no operator")

        return self._operator(self._parent._execute())


@dataclass(frozen=True)
class KeyedStream(Generic[K, T]):
    stream: DataStream[T]
    key_selector: Callable[[T], K]

    def count(self) -> DataStream[tuple[K, int]]:
        namespace = "keyed_count"

        def operator(values: Iterable[T]) -> Iterator[tuple[K, int]]:
            backend = self.stream.environment.state_backend
            for value in values:
                key = self.key_selector(value)
                current = backend.get(namespace, key, 0) + 1
                backend.set(namespace, key, current)
                yield (key, current)

        return DataStream(
            environment=self.stream.environment,
            parent=self.stream,
            operator=operator,
            operation="keyed_count",
        )

    def reduce(self, function: Callable[[T, T], T]) -> DataStream[tuple[K, T]]:
        namespace = "keyed_reduce"

        def operator(values: Iterable[T]) -> Iterator[tuple[K, T]]:
            backend = self.stream.environment.state_backend
            for value in values:
                key = self.key_selector(value)
                previous = backend.get(namespace, key)
                current = value if previous is None else function(previous, value)
                backend.set(namespace, key, current)
                yield (key, current)

        return DataStream(
            environment=self.stream.environment,
            parent=self.stream,
            operator=operator,
            operation="keyed_reduce",
        )

    def tumbling_window(self, size: int) -> "WindowedStream[K, T]":
        if size <= 0:
            raise ValueError("window size must be positive")
        return WindowedStream(self.stream, self.key_selector, size)

    def tumbling_window_with_watermark(self, size: int) -> "WatermarkWindowedStream[K, T]":
        if size <= 0:
            raise ValueError("window size must be positive")
        return WatermarkWindowedStream(self.stream, self.key_selector, size)


@dataclass(frozen=True)
class WindowedStream(Generic[K, T]):
    stream: DataStream[Event[T]]
    key_selector: Callable[[T], K]
    size: int

    def sum(self, value_selector: Callable[[T], V]) -> DataStream[WindowResult[K, V]]:
        def operator(values: Iterable[Event[T]]) -> Iterator[WindowResult[K, V]]:
            windows: dict[tuple[K, int], V] = {}
            order: list[tuple[K, int]] = []
            for event in values:
                key = self.key_selector(event.value)
                start = (event.timestamp // self.size) * self.size
                window_key = (key, start)
                if window_key not in windows:
                    windows[window_key] = value_selector(event.value)
                    order.append(window_key)
                else:
                    windows[window_key] = windows[window_key] + value_selector(
                        event.value
                    )

            for key, start in order:
                yield WindowResult(
                    key=key,
                    start=start,
                    end=start + self.size,
                    value=windows[(key, start)],
                )

        return DataStream(
            environment=self.stream.environment,
            parent=self.stream,
            operator=operator,
            operation="tumbling_window_sum",
        )


@dataclass(frozen=True)
class WatermarkWindowedStream(Generic[K, T]):
    stream: DataStream[Event[T]]
    key_selector: Callable[[T], K]
    size: int

    def sum(self, value_selector: Callable[[T], V]) -> DataStream[WindowResult[K, V]]:
        def operator(values: Iterable[Event[T]]) -> Iterator[WindowResult[K, V]]:
            windows: dict[tuple[K, int], V] = {}
            emitted: set[tuple[K, int]] = set()
            backend = self.stream.environment.state_backend

            for event in values:
                key = self.key_selector(event.value)
                start = (event.timestamp // self.size) * self.size
                window_key = (key, start)
                if window_key not in emitted:
                    if window_key not in windows:
                        windows[window_key] = value_selector(event.value)
                    else:
                        windows[window_key] = windows[window_key] + value_selector(
                            event.value
                        )

                watermark = backend.get("watermarks", "current")
                if watermark is None:
                    continue

                ready = [
                    candidate
                    for candidate in windows
                    if candidate not in emitted and candidate[1] + self.size <= watermark
                ]
                for ready_key in sorted(ready, key=lambda item: (item[1], str(item[0]))):
                    emitted.add(ready_key)
                    ready_key_value, ready_start = ready_key
                    yield WindowResult(
                        key=ready_key_value,
                        start=ready_start,
                        end=ready_start + self.size,
                        value=windows[ready_key],
                    )

            for ready_key in sorted(windows, key=lambda item: (item[1], str(item[0]))):
                if ready_key in emitted:
                    continue
                ready_key_value, ready_start = ready_key
                yield WindowResult(
                    key=ready_key_value,
                    start=ready_start,
                    end=ready_start + self.size,
                    value=windows[ready_key],
                )

        return DataStream(
            environment=self.stream.environment,
            parent=self.stream,
            operator=operator,
            operation="watermark_tumbling_window_sum",
        )
