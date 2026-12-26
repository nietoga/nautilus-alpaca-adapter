"""Boundaries between execution services, broker I/O and durable storage."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from nautilus_trader.core import UUID4
    from nautilus_trader.model import (
        ClientOrderId,
        InstrumentId,
        StrategyId,
        Venue,
        VenueOrderId,
    )

from .checkpoints import CheckpointStore
from .ownership import AllocationFill, OrderOwner
from .state import OrderState


class SubmissionPaused(RuntimeError):
    """A queued write was stopped before network dispatch."""


class HealthPort(Protocol):
    counts: dict
    pending: bool
    paused: Path | None
    exposure_mismatch: bool
    stale_seconds: int
    data: bool
    orders: bool
    subscriptions: set
    confirmed: set
    last: dict
    halted: set

    def status(self) -> dict: ...


class BrokerPort(Protocol):
    health: HealthPort | None
    mode: str
    feed: str
    write_guard: Callable[[], bool] | None
    stop_file: Path | None

    async def request(
        self, path: str, method: str = "GET", body=None, *, data=False, **query
    ): ...
    async def stream(self, data: bool): ...


class JournalPort(CheckpointStore, Protocol):
    def import_actions(self, events, positions, day=None): ...

    scope: str
    stop: Path

    def claim(self): ...
    def reserve(self, body: dict, owner: OrderOwner | None = None) -> bool: ...
    def linked_groups(self) -> list[list[dict]]: ...
    def reserve_many(self, rows, owners=None, linked=False) -> bool: ...
    def pending(self) -> dict: ...
    def finish(self, cid, status): ...
    def record(self, cid, event): ...
    def apply_fills(self, cid: str, fills: list[AllocationFill]): ...
    def owner(self, cid: str) -> OrderOwner | None: ...
    def sale_snapshot(self, orders): ...
    def replacement(self, cid: str, venue: str, alias: str) -> dict | None: ...
    def venues(self) -> dict[str, str]: ...
    def pin(self, cid: str, venue: str) -> None: ...
    def bind(self, cid, alias, body, venue=None): ...
    def bindings(self) -> dict: ...
    def filled_quantity(self, cid: str) -> int: ...
    def allocations(self) -> list[dict]: ...


class CachePort(Protocol):
    def order(self, client_order_id: ClientOrderId) -> Any: ...
    def orders_open(
        self,
        *,
        venue: Venue,
        instrument_id: InstrumentId | None,
        strategy_id: StrategyId | None,
    ) -> list: ...
    def instrument(self, instrument_id: InstrumentId) -> Any: ...
    def venue_order_id(self, client_order_id: ClientOrderId) -> Any: ...


@dataclass(frozen=True, slots=True)
class EventPort:
    submitted: Callable[[object], None]
    accepted: Callable[[object, VenueOrderId, int], None]
    denied: Callable[[object, str], None]
    rejected: Callable[[object, str, int, bool], None]
    cancel_denied: Callable[[object, str, int, UUID4 | None], None]
    cancel_rejected: Callable[[object, VenueOrderId | None, str, int], None]
    modify_rejected: Callable[[object, VenueOrderId | None, str, int], None]
    canceled: Callable[[object, VenueOrderId | None, int], None]
    expired: Callable[[object, VenueOrderId | None, int], None]
    filled: Callable[..., None]
    updated: Callable[..., None]
    report: Callable[..., None]


AsyncCall = Callable[..., Awaitable[Any]]


@dataclass(frozen=True, slots=True, kw_only=True)
class SessionPorts:
    orders: OrderState
    api: BrokerPort
    journal: JournalPort
    events: EventPort
    now: Callable[[], int]
    persist: AsyncCall
    finish: Callable[[str, str], Awaitable[None]]


@dataclass(frozen=True, slots=True, kw_only=True)
class CommandPorts(SessionPorts):
    cache: CachePort
    connected: Callable[[], bool]
    create_task: Callable[..., object]
    preflight: AsyncCall
    recover: AsyncCall
    update: AsyncCall
    bind: AsyncCall


@dataclass(frozen=True, slots=True, kw_only=True)
class UpdatePorts(SessionPorts):
    disconnect: Callable[[], None]
    pin: AsyncCall
    recover: AsyncCall
    account: AsyncCall


@dataclass(frozen=True, slots=True, kw_only=True)
class ReconciliationPorts(SessionPorts):
    cache: CachePort
    disconnect: Callable[[], None]
    pin: AsyncCall
    bind: AsyncCall
    account: AsyncCall
    strategies: tuple
    account_id: object
    trader_id: object
    client_id: object
