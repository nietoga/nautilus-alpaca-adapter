"""In-memory state for one execution session. Durable ownership lives in the journal."""

import asyncio
from dataclasses import dataclass, field
from decimal import Decimal
from typing import TYPE_CHECKING, Protocol

from .ownership import verify_identity

if TYPE_CHECKING:
    from nautilus_trader.model import InstrumentId


class OrderSideView(Protocol):
    @property
    def name(self) -> str: ...


class OrderView(Protocol):
    @property
    def instrument_id(self) -> InstrumentId: ...
    @property
    def strategy_id(self) -> object: ...
    @property
    def init_id(self) -> object: ...
    @property
    def order_list_id(self) -> object: ...
    @property
    def side(self) -> OrderSideView: ...


@dataclass
class OrderState:
    local: dict[str, OrderView] = field(default_factory=dict)
    accepted: set[str] = field(default_factory=set)
    closed: set[str] = field(default_factory=set)
    canceling: set[str] = field(default_factory=set)
    trades: set[str] = field(default_factory=set)
    executed: dict[str, Decimal] = field(default_factory=dict)
    submitted_at: dict[str, float] = field(default_factory=dict)
    inherited: dict[str, dict] = field(default_factory=dict)
    bindings: dict[str, str] = field(default_factory=dict)
    reverse: dict[str, str] = field(default_factory=dict)
    venue_ids: dict[str, str] = field(default_factory=dict)
    # Acquire in this order when nested. Storage never calls back into execution.
    submit_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    control: asyncio.Lock = field(default_factory=asyncio.Lock)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    storage_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def finish(self, cid: str):
        self.closed.add(cid)
        self.canceling.discard(cid)
        self.inherited.pop(cid, None)
        self.submitted_at.pop(cid, None)

    def bind(self, cid: str, alias: str, venue_id: str):
        self.bindings[cid] = alias
        self.reverse[alias] = cid
        self.venue_ids[cid] = venue_id

    def broker_id(self, key: str) -> str:
        return self.bindings.get(key, key)

    def logical(self, row: dict) -> dict:
        key = self.reverse.get(row["client_order_id"])
        if key is None:
            return row
        return {**row, "client_order_id": key}

    def owned_row(self, row: dict) -> bool:
        key = self.logical(row)["client_order_id"]
        return (
            row["client_order_id"] == self.broker_id(key)
            and self.venue_ids.get(key) == row["id"]
            and bool(row["id"])
        )

    def validate_snapshot(self, rows, active, pending, body=None):
        # Validate raw broker IDs before normalizing replacement aliases. A
        # previous version can have the same logical ID but a smaller size.
        visible = set()
        for raw in rows:
            row = self.logical(raw)
            key = row["client_order_id"]
            if key in visible:
                raise ValueError("Duplicate open order ID")
            visible.add(key)
            if key not in active:
                if (
                    key in self.local
                    or key in self.venue_ids
                    or (
                        body is not None
                        and (
                            key == body["client_order_id"]
                            or row["symbol"] == body["symbol"]
                        )
                    )
                ):
                    raise ValueError("Unmanaged or stale broker order on target")
                continue
            if not self.owned_row(raw) or key not in pending:
                raise ValueError("Open order identity has not reconciled")
            try:
                verify_identity(pending[key], row)
            except RuntimeError as exc:
                raise ValueError("Open order terms have not reconciled") from exc
            if Decimal(row["filled_qty"]) != self.executed.get(key, 0):
                raise ValueError("Open order fills have not reconciled")
        if active - visible:
            raise ValueError("Open orders have not reconciled")
