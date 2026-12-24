"""Check low-priced, non-extended paper orders and cancel only this probe's IDs."""

import asyncio
from datetime import datetime
from urllib.error import HTTPError
from uuid import uuid4

from alpaca_adapter.journal import STATE
from alpaca_adapter.operations import inspect_account
from alpaca_adapter.transport import Transport


async def probe(api, kind):
    clock = await api.request("/clock")
    if api.mode != "paper" or (STATE / "STOP").exists():
        raise RuntimeError("Requires unpaused paper mode")
    if clock["is_open"]:
        latest = await api.request("/stocks/AAPL/quotes/latest", data=True, feed="iex")
        if latest["quote"]["bp"] < 100:
            raise RuntimeError("Probe requires an AAPL bid above $100")
    elif (
        datetime.fromisoformat(clock["next_open"])
        - datetime.fromisoformat(clock["timestamp"])
    ).total_seconds() < 600:
        raise RuntimeError("Too close to market open")
    cid = "check-" + uuid4().hex
    body = {
        "client_order_id": cid,
        "symbol": "AAPL",
        "qty": "1",
        "side": "buy",
        "limit_price": "1.00",
        "time_in_force": "day",
        "type": "limit",
        "extended_hours": False,
    }
    if kind in ("bracket", "oto"):
        body.update(order_class=kind, take_profit={"limit_price": "2.00"})
        if kind == "bracket":
            body["stop_loss"] = {"stop_price": "0.50"}
    if kind == "notional":
        body.pop("qty")
        body["notional"] = "1.00"
    if kind == "fractional":
        body["qty"] = "0.5"
        body["limit_price"] = "3.00"
    ids = {cid}
    try:
        row = await api.request("/orders", "POST", body)
        if row["client_order_id"] != cid:
            raise RuntimeError("Unexpected paper response")
        print(
            kind,
            row["status"],
            row["qty"],
            [
                (r["type"], r["status"], r["client_order_id"] == cid)
                for r in row.get("legs") or []
            ],
            flush=True,
        )
        if kind == "replace":
            new = "check-" + uuid4().hex
            ids.add(new)
            await asyncio.sleep(1)
            replacement = await api.request(
                "/orders/" + row["id"],
                "PATCH",
                {"limit_price": "1.01", "client_order_id": new},
            )
            print(
                "replace",
                replacement["status"],
                replacement["replaces"] == row["id"],
                replacement["client_order_id"] == new,
                flush=True,
            )
    finally:
        for attempt in range(6):
            await asyncio.sleep(1)
            opened = await api.request("/orders", status="open", limit=500)
            owned = [r for r in opened if r["client_order_id"] in ids]
            if not owned:
                break
            for order in owned:
                if order["status"] not in ("pending_cancel", "pending_replace"):
                    try:
                        await api.request("/orders/" + order["id"], "DELETE")
                    except HTTPError as exc:
                        if exc.code not in (404, 422):
                            raise
        final = await inspect_account(api)
        if final["orders"] or final["positions"]:
            raise RuntimeError("Check paper account for outstanding orders or exposure")


async def main():
    api = Transport("paper")
    state = await inspect_account(api)
    if state["orders"] or state["positions"]:
        raise RuntimeError("Requires flat paper account")
    for kind in ("replace", "bracket", "oto", "fractional", "notional"):
        try:
            await probe(api, kind)
        except HTTPError as exc:
            print(kind, exc.code, exc.read()[:160])
    print("Paper account verified flat")


if __name__ == "__main__":
    asyncio.run(main())
