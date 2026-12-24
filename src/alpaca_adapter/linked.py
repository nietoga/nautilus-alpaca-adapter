"""Translate common long-equity Nautilus contingent lists to Alpaca payloads."""

from decimal import Decimal


def linked_payload(orders, payload):
    if len(orders) not in (2, 3):
        raise ValueError("Expected entry with exits or a pair of exits")
    rows = [payload(o) for o in orders]
    first = rows[0]
    if any(
        any(r[k] != first[k] for k in ("symbol", "time_in_force", "qty"))
        or r["extended_hours"]
        or r["time_in_force"] not in ("day", "gtc")
        or Decimal(r["qty"]) % 1
        for r in rows
    ):
        raise ValueError(
            "Linked orders require equal whole shares, symbol and regular TIF"
        )
    exits = [r for r in rows if r["side"] == "sell"]
    limits = [r for r in exits if r["type"] == "limit"]
    stops = [r for r in exits if r["type"] in ("stop", "stop_limit")]
    if len(limits) > 1 or len(stops) > 1 or len(limits) + len(stops) != len(exits):
        raise ValueError("Invalid contingent exits")
    if first["side"] == "buy":
        if first["type"] not in ("market", "limit") or len(exits) != len(rows) - 1:
            raise ValueError("Only long entries with sell exits supported")
        if any(str(o.parent_order_id) != first["client_order_id"] for o in orders[1:]):
            raise ValueError("Invalid exit parent")
        kind = "bracket" if len(exits) == 2 else "oto"
    else:
        if (
            len(exits) != 2
            or first["type"] != "limit"
            or str(orders[1].client_order_id)
            not in [str(k) for k in orders[0].linked_order_ids or []]
        ):
            raise ValueError("Expected linked OCO with take profit first")
        kind = "oco"
    request = {**first, "order_class": kind}
    if kind == "oco":
        request.pop("limit_price")
    if limits:
        request["take_profit"] = {"limit_price": limits[0]["limit_price"]}
    if stops:
        request["stop_loss"] = {
            key: stops[0][key]
            for key in ("stop_price", "limit_price")
            if key in stops[0]
        }
    if (
        limits
        and stops
        and Decimal(limits[0]["limit_price"]) <= Decimal(stops[0]["stop_price"])
    ):
        raise ValueError("Take profit must exceed stop")
    return request, rows


def match_group(rows, parent):
    """Only accept exits returned in the authenticated parent's nested response."""
    from .ownership import verify_identity

    verify_identity(rows[0], parent)
    expected = (
        "oco" if rows[0]["side"] == "sell" else ("bracket" if len(rows) == 3 else "oto")
    )
    if parent.get("order_class") != expected:
        raise RuntimeError("Unexpected linked order class")
    legs = parent.get("legs") or []
    if len(legs) != len(rows) - 1:
        raise RuntimeError("Unexpected leg count")
    result = [parent]
    for body in rows[1:]:
        matches = [leg for leg in legs if leg["type"] == body["type"]]
        if len(matches) != 1:
            raise RuntimeError("Unexpected broker leg")
        leg = matches[0]
        verify_identity(dict(body, client_order_id=leg["client_order_id"]), leg)
        result.append(leg)
    for field in ("id", "client_order_id"):
        if not all(r[field] for r in result) or len({r[field] for r in result}) != len(
            rows
        ):
            raise RuntimeError("Invalid linked identities")
    return result
