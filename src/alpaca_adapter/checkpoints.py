"""Explicit JSON state for a single registered strategy. No executable payloads."""

import json
from dataclasses import dataclass
from typing import Protocol


class CheckpointStore(Protocol):
    def load_checkpoint(self, trader: str, strategy: str) -> tuple[int, str | None]: ...
    def save_checkpoint(
        self, trader: str, strategy: str, revision: int, value: str
    ) -> None: ...


@dataclass
class Checkpoint:
    store: CheckpointStore
    trader: str
    strategy: str
    revision: int = 0

    def load(self):
        self.revision, value = self.store.load_checkpoint(self.trader, self.strategy)
        return json.loads(value) if value is not None else None

    def save(self, state: dict):
        if not isinstance(state, dict):
            raise TypeError("Expected strategy state dictionary")
        encoded = json.dumps(
            state, allow_nan=False, sort_keys=True, separators=(",", ":")
        )
        self.store.save_checkpoint(self.trader, self.strategy, self.revision, encoded)
        self.revision += 1
