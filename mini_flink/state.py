from copy import deepcopy
from typing import Any


class StateBackend:
    """A tiny in-memory state backend for learning checkpoint semantics."""

    def __init__(self) -> None:
        self._state: dict[str, dict[Any, Any]] = {}

    def get(self, namespace: str, key: Any, default: Any = None) -> Any:
        return self._state.get(namespace, {}).get(key, default)

    def set(self, namespace: str, key: Any, value: Any) -> None:
        self._state.setdefault(namespace, {})[key] = value

    def snapshot(self) -> dict[str, dict[Any, Any]]:
        return deepcopy(self._state)

    def restore(self, snapshot: dict[str, dict[Any, Any]]) -> None:
        self._state = deepcopy(snapshot)

    def clear(self) -> None:
        self._state.clear()
