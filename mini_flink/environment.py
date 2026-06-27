from collections.abc import Iterable
from typing import TypeVar

from mini_flink.datastream import DataStream
from mini_flink.state import StateBackend

T = TypeVar("T")


class StreamExecutionEnvironment:
    """Entry point for creating Mini Flink DataStreams."""

    def __init__(self) -> None:
        self.state_backend = StateBackend()

    def from_collection(self, values: Iterable[T]) -> DataStream[T]:
        return DataStream(environment=self, source=tuple(values), operation="source")

    def snapshot(self) -> dict:
        return self.state_backend.snapshot()

    def restore(self, snapshot: dict) -> None:
        self.state_backend.restore(snapshot)

    def current_watermark(self) -> int | None:
        return self.state_backend.get("watermarks", "current")

    def watermark_history(self) -> list[int]:
        return list(self.state_backend.get("watermarks", "history", []))

    def late_events(self) -> list:
        return list(self.state_backend.get("watermarks", "late_events", []))
