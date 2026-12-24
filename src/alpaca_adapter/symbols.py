"""One symbol format for settings, history requests and native instruments."""

import re


def validate_symbol(symbol: str) -> None:
    if not isinstance(symbol, str) or not re.fullmatch(
        r"[A-Z][A-Z0-9.-]{0,15}", symbol
    ):
        raise ValueError("Expected a US equity symbol")
