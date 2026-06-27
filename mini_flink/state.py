from copy import deepcopy
from typing import Any


class CheckpointStore:
    """Stores named state snapshots, similar to a tiny checkpoint coordinator."""

    def __init__(self) -> None:
        self._snapshots: dict[int, dict[str, dict[Any, Any]]] = {}
        self._latest_checkpoint_id: int | None = None

    def save(self, checkpoint_id: int, snapshot: dict[str, dict[Any, Any]]) -> None:
        self._snapshots[checkpoint_id] = deepcopy(snapshot)
        self._latest_checkpoint_id = checkpoint_id

    def load(self, checkpoint_id: int | None = None) -> dict[str, dict[Any, Any]]:
        selected_id = self._latest_checkpoint_id if checkpoint_id is None else checkpoint_id
        if selected_id is None or selected_id not in self._snapshots:
            raise ValueError("checkpoint does not exist")
        return deepcopy(self._snapshots[selected_id])

    def latest_checkpoint_id(self) -> int | None:
        return self._latest_checkpoint_id

    def checkpoint_ids(self) -> list[int]:
        return sorted(self._snapshots)


class StateBackend:
    """A tiny in-memory state backend for learning checkpoint semantics."""

    def __init__(self) -> None:
        self._state: dict[str, dict[Any, Any]] = {}

    def get(self, namespace: str, key: Any, default: Any = None) -> Any:
        return self._state.get(namespace, {}).get(key, default)

    def set(self, namespace: str, key: Any, value: Any) -> None:
        self._state.setdefault(namespace, {})[key] = value

    def increment(self, namespace: str, key: Any, amount: int = 1) -> int:
        current = self.get(namespace, key, 0) + amount
        self.set(namespace, key, current)
        return current

    def namespace(self, namespace: str) -> dict[Any, Any]:
        return deepcopy(self._state.get(namespace, {}))

    def namespaces(self) -> list[str]:
        return sorted(self._state)

    def snapshot(self) -> dict[str, dict[Any, Any]]:
        return deepcopy(self._state)

    def restore(self, snapshot: dict[str, dict[Any, Any]]) -> None:
        self._state = deepcopy(snapshot)

    def clear(self) -> None:
        self._state.clear()
