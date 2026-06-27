from copy import deepcopy
from typing import Generic, TypeVar

T = TypeVar("T")


class CollectSink(Generic[T]):
    """A tiny transactional sink used to explain at-least/exactly-once output."""

    def __init__(self) -> None:
        self._committed: list[T] = []
        self._pending: dict[int, list[T]] = {}
        self._committed_transactions: set[int] = set()

    def begin_transaction(self, transaction_id: int) -> None:
        self._pending[transaction_id] = []

    def invoke(self, transaction_id: int, value: T) -> None:
        if transaction_id not in self._pending:
            self.begin_transaction(transaction_id)
        self._pending[transaction_id].append(value)

    def commit(self, transaction_id: int) -> None:
        if transaction_id in self._committed_transactions:
            self._pending.pop(transaction_id, None)
            return
        self._committed.extend(self._pending.pop(transaction_id, []))
        self._committed_transactions.add(transaction_id)

    def abort(self, transaction_id: int) -> None:
        self._pending.pop(transaction_id, None)

    def values(self) -> list[T]:
        return list(self._committed)

    def snapshot(self) -> dict:
        return {
            "committed": deepcopy(self._committed),
            "pending": deepcopy(self._pending),
            "committed_transactions": set(self._committed_transactions),
        }

    def restore(self, snapshot: dict) -> None:
        self._committed = deepcopy(snapshot["committed"])
        self._pending = deepcopy(snapshot["pending"])
        self._committed_transactions = set(snapshot["committed_transactions"])
