"""Broker administration and strategy-independent Nautilus runner."""

import argparse
import asyncio
import importlib
import json
import logging
import signal
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path

import nautilus_trader
from nautilus_trader.model import Equity, Symbol
from nautilus_trader.trading import Strategy, StrategyConfig

from .alerts import Alerts
from .catalog import AlpacaSource, Catalog, aggregate
from .config import Settings
from .health import Health
from .journal import STATE, backup_database
from .operations import (
    actions,
    activities,
    allocation_snapshot,
    emergency_cancel,
    inspect_account,
)
from .primitives import USD, VENUE, iid, price
from .transport import Transport


class Monitor(Strategy):
    symbols: tuple[str, ...]

    def on_start(self):
        for symbol in self.symbols:
            self.subscribe_quotes(iid(symbol))


def component(settings, factory):
    if factory:
        module, fn = factory.split(":")
        return getattr(importlib.import_module(module), fn)(settings)
    monitor = Monitor(StrategyConfig())
    monitor.symbols = settings.symbols
    return monitor


def replay(settings, args):
    if settings.mode != "backtest" or not args.days:
        raise ValueError("Backtest mode and --days required")
    if len(set(args.kinds)) != len(args.kinds):
        raise ValueError("Duplicate record type")
    pinned = json.loads(args.manifest.read_text()) if args.manifest else None
    if args.bars and "trades" not in args.kinds:
        raise ValueError("Bar aggregation requires trades")
    threshold = False
    if args.bars:
        step, unit = args.bars.split("-")
        threshold = unit in ("TICK", "VOLUME", "VALUE")
    engine = settings.build(bar_execution=not threshold)
    catalog = Catalog(args.root, settings.feed)
    manifest = {
        "settings": asdict(settings),
        "nautilus": nautilus_trader.__version__,
        "factory": args.factory,
        "inputs": {},
        "bars": args.bars,
    }
    for key in ("limits", "actions_file"):
        manifest["settings"].pop(
            key, None
        )  # Broker settings do not change replay inputs.
    try:
        for symbol in settings.symbols:
            engine.add_instrument(
                Equity(iid(symbol), Symbol(symbol), USD, 6, price("0.010000"), 0, 0)
            )
            for day in sorted(set(args.days)):
                for kind in args.kinds:
                    key = f"{symbol}/{day}/{kind}"
                    values, meta = catalog.read(
                        symbol, day, kind, pinned["inputs"][key] if pinned else None
                    )
                    manifest["inputs"][f"{symbol}/{day}/{kind}"] = meta
                    if args.bars and kind == "trades":
                        if threshold:
                            # Threshold bars are strategy data. Only raw ticks drive fills.
                            engine.add_data(values)
                        values = aggregate(
                            values, unit, int(step), meta["open"], meta["close"]
                        )
                    if not values:
                        raise ValueError("No complete records")
                    engine.add_data(values)
        if pinned and json.loads(json.dumps(manifest)) != pinned:
            raise ValueError("Snapshot configuration or software version differs")
        engine.add_strategy(component(settings, args.factory))
        engine.run()
        args.output.mkdir(exist_ok=False, parents=True)
        for kind in ("account", "orders", "fills", "positions"):
            frame = (
                engine.generate_account_report(venue=VENUE)
                if kind == "account"
                else getattr(engine, f"generate_{kind}_report")()
            )
            frame.to_csv(args.output / f"{kind}.csv")
        (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2))
        return {"output": str(args.output)}
    finally:
        engine.dispose()


async def run(settings, args):
    if settings.mode == "backtest":
        raise ValueError("Use replay")
    health = Health(settings.mode != "sandbox", settings.stale_seconds)
    node = settings.build(
        allow_live=args.allow_live,
        health=health,
        strategies=(component(settings, args.factory),),
    )
    handle = node.handle()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, handle.stop)
    server = await health.serve(args.port)
    monitor = asyncio.create_task(health.monitor(Alerts(settings.mode)))
    try:
        async with server:
            await node.run_async()
    finally:
        monitor.cancel()
        await asyncio.gather(monitor, return_exceptions=True)
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.remove_signal_handler(sig)


def parallel_job(path, args):
    from copy import copy

    options = copy(args)
    options.output = args.output / Path(path).stem
    return replay(Settings.read(path), options)


def batch(args):
    from concurrent.futures import ProcessPoolExecutor
    from itertools import repeat
    from multiprocessing import get_context

    names = [Path(p).stem for p in args.profiles]
    if len(set(names)) != len(names) or any(
        Settings.read(p).mode != "backtest" for p in args.profiles
    ):
        raise ValueError("Choose distinct backtest profile names")
    with ProcessPoolExecutor(
        max_workers=min(4, len(names)), mp_context=get_context("spawn")
    ) as pool:
        return list(pool.map(parallel_job, args.profiles, repeat(args)))


async def dispatch(args):
    if args.profiles:
        if args.command != "replay":
            raise ValueError("Batch execution requires replay")
        return batch(args)
    if args.command == "pause":
        STATE.mkdir(exist_ok=True, parents=True)
        (STATE / "STOP").touch()
        return {"paused": True}
    if args.command == "backup":
        if not (STATE / "orders.sqlite3").exists():
            raise FileNotFoundError("No journal")
        backup_database(STATE / "orders.sqlite3", args.output)
        return {"backup": str(args.output)}
    settings = Settings.read(args.config)
    if args.command == "run":
        return await run(settings, args)
    if args.command == "replay":
        return replay(settings, args)
    if args.command in ("sync", "actions"):
        if not args.start or not args.end:
            raise ValueError("Set --start and --end")
        api = Transport(read_only=True, feed=settings.feed)
        if args.command == "actions":
            return await actions(
                api, settings.symbols, args.start, args.end, args.output
            )
        entries = await Catalog(args.root, settings.feed).sync(
            AlpacaSource(api),
            settings.symbols,
            args.start,
            args.end,
            args.kinds,
            args.refresh,
        )
        return {"partitions": len(entries), "rows": sum(x["rows"] for x in entries)}
    if settings.mode not in ("paper", "live"):
        raise ValueError("Select a broker mode")
    if args.command == "cancel":
        if not args.confirm_cancel or (settings.mode == "live" and not args.allow_live):
            raise ValueError("Explicit cancellation confirmation required")
        return await emergency_cancel(
            Transport(settings.mode, allow_live=args.allow_live)
        )
    api = Transport(settings.mode, read_only=True)
    if args.command == "allocations":
        return await allocation_snapshot(api)
    if args.command in ("activities", "audit"):
        if not args.start:
            raise ValueError("Set --start")
        if args.command == "audit":
            return await activities(
                api,
                args.start,
                args.opening_cash,
                benchmark_feed=settings.feed,
                max_age_seconds=settings.stale_seconds,
            )
        return await activities(api, args.start, args.opening_cash)
    return await inspect_account(api)


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    p = argparse.ArgumentParser()
    p.add_argument(
        "--version",
        action="version",
        version="%(prog)s " + version("nautilus-alpaca-adapter"),
    )
    p.add_argument(
        "command",
        choices=[
            "run",
            "replay",
            "sync",
            "pause",
            "cancel",
            "backup",
            "inspect",
            "allocations",
            "activities",
            "audit",
            "actions",
        ],
    )
    p.add_argument("--config", default="configs/sandbox.toml")
    p.add_argument("--port", type=int, default=8787)
    p.add_argument("--allow-live", action="store_true")
    p.add_argument("--confirm-cancel", action="store_true")
    p.add_argument("--factory")
    p.add_argument("--manifest", type=Path)
    p.add_argument("--profiles", nargs="+")
    p.add_argument("--root", type=Path, default=Path("data/catalog"))
    p.add_argument("--output", type=Path, default=Path("results/replay"))
    p.add_argument("--days", nargs="+")
    p.add_argument("--opening-cash")
    p.add_argument("--start")
    p.add_argument("--end")
    p.add_argument(
        "--kinds", nargs="+", choices=["trades", "quotes"], default=["trades", "quotes"]
    )
    p.add_argument("--bars", help="e.g. 5-MINUTE, 100-TICK, 1000-VOLUME, 5000-VALUE")
    p.add_argument("--refresh", action="store_true")
    args = p.parse_args()
    result = asyncio.run(dispatch(args))
    if result is not None:
        print(json.dumps(result))
        if isinstance(result, dict) and result.get("matched") is False:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
