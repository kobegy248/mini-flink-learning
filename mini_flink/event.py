from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar("T")
K = TypeVar("K")
V = TypeVar("V")


@dataclass(frozen=True)
class Event(Generic[T]):
    value: T
    timestamp: int


@dataclass(frozen=True)
class WindowResult(Generic[K, V]):
    key: K
    start: int
    end: int
    value: V
