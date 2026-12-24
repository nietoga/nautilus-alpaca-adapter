from unittest.mock import AsyncMock, Mock, patch

from nautilus_trader.core import UUID4
from nautilus_trader.live import ExecutionClientConfig
from nautilus_trader.model import (
    ClientOrderId,
    MarketOrder,
    OrderSide,
    StrategyId,
    TimeInForce,
    TraderId,
)

from alpaca_adapter.execution import AlpacaExecutionFactory
from alpaca_adapter.health import Health
from alpaca_adapter.primitives import iid, qty

TIME = "2026-12-01T14:30:00.123456789Z"
ROW = {
    "symbol": "MU",
    "id": "venue-1",
    "side": "buy",
    "client_order_id": "order-1",
    "status": "new",
    "type": "market",
    "time_in_force": "day",
    "qty": "2",
    "filled_qty": "0",
    "submitted_at": TIME,
    "updated_at": TIME,
}


def market(symbol="MU"):
    return MarketOrder(
        TraderId("TRADER-001"),
        StrategyId("TEST-001"),
        iid(symbol),
        ClientOrderId("order-1"),
        OrderSide.BUY,
        qty(2),
        UUID4(),
        1,
        TimeInForce.DAY,
        False,
        False,
    )


# Unit tests own the event loop. Do not allocate a thread-bound native runtime
# inside mock reference cycles. The process tests use the real runtime.
@patch("nautilus_trader.live.clients.ClientRuntime", new=lambda _: None)
def execution():
    client = AlpacaExecutionFactory(broker_factory=Mock()).create(
        name="ALPACA",
        config=ExecutionClientConfig(),
        cache=Mock(),
        clock=Mock(timestamp_ns=Mock(return_value=10)),
        trader_id=market().trader_id,
    )
    client.initialize_session()
    client.api = Mock(request=AsyncMock())
    client.api.health = Health(True, 60, data=True, orders=True)
    client.account = AsyncMock()
    client.preflight = AsyncMock()
    client.ready = True
    client.reader = Mock(done=Mock(return_value=False))
    client.journal = Mock()
    client.journal.allocations.return_value = []
    client.journal.stop.exists.return_value = False
    client.orders.local = {"order-1": market()}
    client.generate_order_submitted = Mock()
    client.generate_order_accepted = Mock()
    client.generate_order_filled = Mock()
    client.generate_order_canceled = Mock()
    client.create_task = Mock()
    client._handle_report = Mock()
    client.generate_order_denied = Mock()
    client.generate_order_rejected = Mock()
    client.generate_order_cancel_rejected = Mock()
    client.generate_order_modify_rejected = Mock()
    client.generate_order_expired = Mock()
    client.generate_order_updated = Mock()
    return client
