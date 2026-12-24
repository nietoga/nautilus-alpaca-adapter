import json
import logging
from decimal import Decimal
from urllib.parse import quote

from nautilus_trader.live import (
    BarsResponse,
    InstrumentProvider,
    QuotesResponse,
    TradesResponse,
)
from nautilus_trader.live.clients import DataClient, DataClientFactory
from nautilus_trader.model import (
    AggressorSide,
    Bar,
    Equity,
    InstrumentId,
    Price,
    QuoteTick,
    Symbol,
    TradeId,
    TradeTick,
)
from websockets.exceptions import ConnectionClosed

from .history import bar, history
from .precision import increment
from .primitives import USD, VENUE, iid, price, qty, stamp
from .transport import Streaming, Transport

log = logging.getLogger(__name__)

__all__ = [
    "USD",
    "VENUE",
    "AlpacaData",
    "AlpacaDataFactory",
    "AlpacaInstruments",
    "iid",
    "price",
    "qty",
    "quote_prices",
    "stamp",
]


def quote_prices(row) -> tuple[Price, Price]:
    bid, ask = (Decimal(str(row[key])) for key in ("bp", "ap"))
    digits = max(2, -int(bid.as_tuple().exponent), -int(ask.as_tuple().exponent))
    return price(f"{bid:.{digits}f}"), price(f"{ask:.{digits}f}")


class AlpacaInstruments(InstrumentProvider):
    def __init__(self, config, api, clock, ticks=None):
        self.ticks = ticks or {}
        super().__init__(config)
        self.api, self.clock = api, clock

    async def load_async(self, instrument_id, filters=None):
        symbol = str(instrument_id.symbol)
        if iid(symbol) != instrument_id:
            raise ValueError("Wrong venue")
        asset = await self.api.request("/assets/" + quote(symbol))
        if (
            asset["symbol"] != symbol
            or asset["class"] != "us_equity"
            or not asset["tradable"]
        ):
            raise ValueError("Unsupported asset: " + symbol)
        now = self.clock.timestamp_ns()
        step = increment(self.ticks.get(symbol, asset.get("price_increment") or "0.01"))
        self.add(
            Equity(
                instrument_id,
                Symbol(symbol),
                USD,
                max(0, -step.as_tuple().exponent),
                price(format(step, "f")),
                now,
                now,
                lot_size=qty(1),
            )
        )


class AlpacaData(Streaming, DataClient):
    async def _connect(self):
        self.channels: dict[str, set[str]] = {
            "quotes": set(),
            "trades": set(),
            "bars": set(),
        }
        self.bars = {}
        self.channels["statuses"] = set()
        self.confirmed: dict[str, set[str]] = {k: set() for k in self.channels}
        for name in self.config.instrument_provider.load_ids or []:
            await self.load(InstrumentId.from_str(name))
        await self.start_stream(True)
        for name in self.config.instrument_provider.load_ids or []:
            await self.change("statuses", InstrumentId.from_str(name), True)

    async def load(self, instrument_id):
        provider = self.instrument_provider
        if provider is None:
            raise RuntimeError("Missing instrument provider")
        if not provider.find(instrument_id):
            await provider.load_async(instrument_id)
        self._handle_instrument(provider.find(instrument_id))

    async def _subscribe_instrument(self, command):
        for instrument in command.instrument_ids:
            await self.load(instrument)

    async def restore(self):
        self.confirmed = {k: set() for k in self.channels}
        if any(self.channels.values()):
            await self.ws.send(
                json.dumps(
                    {
                        "action": "subscribe",
                        **{k: sorted(v) for k, v in self.channels.items()},
                    }
                )
            )

    async def change(self, kind, instrument, enable):
        sym = str(instrument.symbol)
        if self.api.health:
            if enable:
                self.api.health.subscriptions.add((kind, sym))
            else:
                self.api.health.subscriptions.discard((kind, sym))
                self.api.health.last.pop((kind, sym), None)
        if enable:
            self.channels[kind].add(sym)
        else:
            self.channels[kind].discard(sym)
        request = {"action": "subscribe" if enable else "unsubscribe", kind: [sym]}
        try:
            await self.ws.send(json.dumps(request))
        except ConnectionClosed:
            # Reconnecting subscribes to everything still listed in channels.
            log.info("Stream is down. The %s change for %s will follow", kind, sym)

    async def _subscribe_quotes(self, c):
        for instrument in c.instrument_ids:
            await self.change("quotes", instrument, True)

    async def _unsubscribe_quotes(self, c):
        for instrument in c.instrument_ids:
            await self.change("quotes", instrument, False)

    async def _subscribe_trades(self, c):
        for instrument in c.instrument_ids:
            await self.change("trades", instrument, True)

    async def _unsubscribe_trades(self, c):
        for instrument in c.instrument_ids:
            await self.change("trades", instrument, False)

    async def _subscribe_bars(self, c):
        for bt in c.bar_types:
            if str(bt.spec) != "1-MINUTE-LAST":
                raise ValueError("Stream supports 1-MINUTE-LAST")
            self.bars[str(bt.instrument_id.symbol)] = bt
            await self.change("bars", bt.instrument_id, True)

    async def _unsubscribe_bars(self, c):
        for bt in c.bar_types:
            await self.change("bars", bt.instrument_id, False)
            self.bars.pop(str(bt.instrument_id.symbol), None)

    async def consume(self, rows):
        for row in rows:
            kind = row["T"]
            if kind == "subscription":
                self.confirmed = {k: set(row.get(k, [])) for k in self.channels}
                if getattr(self, "api", None) and self.api.health:
                    self.api.health.confirmed = {
                        (k, s) for k, values in self.confirmed.items() for s in values
                    }
                continue
            if kind == "error":
                raise RuntimeError(row.get("msg"))
            if kind == "s" and self.api.health:
                if row["sc"] in ("T", "3"):
                    self.api.health.halted.discard(row["S"])
                elif (
                    row["sc"] in ("H", "P", "2", "4")
                    or "halt" in row.get("sm", "").lower()
                ):
                    self.api.health.halted.add(row["S"])
                continue
            if kind not in ("q", "t", "b"):
                continue
            sym = row["S"]
            now = self.clock.timestamp_ns()
            t = stamp(row["t"])
            tick: QuoteTick | TradeTick | Bar
            if kind == "q":
                if not 0 < row["bp"] <= row["ap"] or min(row["bs"], row["as"]) <= 0:
                    continue
                tick = QuoteTick(
                    iid(sym),
                    *quote_prices(row),
                    qty(row["bs"]),
                    qty(row["as"]),
                    t,
                    now,
                )
            elif kind == "t":
                tick = TradeTick(
                    iid(sym),
                    price(row["p"]),
                    qty(row["s"]),
                    AggressorSide.NO_AGGRESSOR,
                    TradeId(str(row["i"])),
                    t,
                    now,
                )
            elif sym in self.bars:
                tick = bar(self.bars[sym], row, now)
            else:
                continue
            if getattr(self, "api", None) and self.api.health:
                health = self.api.health
                health.last[
                    ({"q": "quotes", "t": "trades", "b": "bars"}[kind], sym)
                ] = t / 1e9
                health.counts["events_total"] += 1
                health.counts["last_event_age_ms"] = round((now - t) / 1e6)
            self._handle_data(tick)

    async def _request_quotes(self, c):
        await self._ticks(c, "quotes", QuotesResponse)

    async def _request_trades(self, c):
        await self._ticks(c, "trades", TradesResponse)

    async def _ticks(self, c, kind, response):
        instrument = c.instrument_id
        rows = await history(
            self.api,
            str(instrument.symbol),
            kind,
            c.start.isoformat() if c.start else None,
            c.end.isoformat() if c.end else None,
            limit=c.limit,
            feed=self.api.feed,
        )
        now = self.clock.timestamp_ns()
        ticks: list[QuoteTick | TradeTick] = []
        for r in rows:
            if kind == "quotes":
                ticks.append(
                    QuoteTick(
                        instrument,
                        *quote_prices(r),
                        qty(r["bs"]),
                        qty(r["as"]),
                        stamp(r["t"]),
                        now,
                    )
                )
            else:
                ticks.append(
                    TradeTick(
                        instrument,
                        price(r["p"]),
                        qty(r["s"]),
                        AggressorSide.NO_AGGRESSOR,
                        TradeId(str(r["i"])),
                        stamp(r["t"]),
                        now,
                    )
                )
        self._handle_response(
            response(self.client_id, instrument, ticks, c.request_id, now)
        )

    async def _request_bars(self, c):
        bt = c.bar_type
        frame = {"1-MINUTE-LAST": "1Min", "1-DAY-LAST": "1Day", "1-HOUR-LAST": "1Hour"}[
            str(bt.spec)
        ]
        rows = await history(
            self.api,
            str(bt.instrument_id.symbol),
            "bars",
            c.start.isoformat() if c.start else None,
            c.end.isoformat() if c.end else None,
            frame=frame,
            limit=c.limit,
            feed=self.api.feed,
        )
        now = self.clock.timestamp_ns()
        self._handle_response(
            BarsResponse(
                self.client_id,
                bt,
                [bar(bt, x, now) for x in rows[: c.limit or None]],
                c.request_id,
                now,
            )
        )


class AlpacaDataFactory(DataClientFactory):
    def __init__(self, mode="paper", ticks=None, feed="iex", health=None):
        self.ticks = ticks
        self.mode = mode
        self.feed = feed
        self.health = health

    # rc11 checks the factory base at runtime but declares create as static.
    def create(self, *, name, config, cache, clock) -> AlpacaData:  # type: ignore[override]
        api = Transport(self.mode, feed=self.feed, read_only=True)
        api.health = self.health
        provider = AlpacaInstruments(config.instrument_provider, api, clock, self.ticks)
        client = AlpacaData(
            name=name,
            config=config,
            cache=cache,
            clock=clock,
            venue=VENUE,
            instrument_provider=provider,
        )
        client.api = api
        return client
