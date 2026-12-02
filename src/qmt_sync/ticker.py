"""Canonical A-share/ETF security code normalisation (code.EXCHANGE)."""

from __future__ import annotations

import re

from .errors import TickerMappingError

MARKET_ALIASES = {
    "SH": "SH",
    "SSE": "SH",
    "XSHG": "SH",
    "SS": "SH",
    "SZ": "SZ",
    "SZSE": "SZ",
    "XSHE": "SZ",
    "BJ": "BJ",
    "BSE": "BJ",
    "BJSE": "BJ",
}

_WITH_EXCHANGE = re.compile(r"^([0-9]{6})[.\-_]([A-Za-z]{2,4})$")
_PREFIX_EXCHANGE = re.compile(r"^([A-Za-z]{2,4})[.\-_]?([0-9]{6})$")
_PLAIN_CODE = re.compile(r"^([0-9]{6})$")


def infer_market(code: str) -> str:
    if code.startswith(("6", "5", "9")):
        return "SH"
    if code.startswith(("0", "1", "2", "3")):
        return "SZ"
    if code.startswith(("4", "8")):
        return "BJ"
    raise TickerMappingError(f"无法根据代码 {code!r} 推断交易所市场")


def normalize_symbol(symbol: str) -> str:
    """Normalise a security code into ``000001.SZ`` / ``600000.SH`` / ``430047.BJ``."""
    raw = str(symbol).strip()
    if not raw:
        raise TickerMappingError("证券代码不能为空")
    if match := _WITH_EXCHANGE.match(raw):
        code, market = match.group(1), MARKET_ALIASES.get(match.group(2).upper())
        if not market:
            raise TickerMappingError(f"未知市场后缀: {symbol!r}")
        return f"{code}.{market}"
    if match := _PREFIX_EXCHANGE.match(raw):
        market, code = MARKET_ALIASES.get(match.group(1).upper()), match.group(2)
        if not market:
            raise TickerMappingError(f"未知市场前缀: {symbol!r}")
        return f"{code}.{market}"
    if match := _PLAIN_CODE.match(raw):
        code = match.group(1)
        return f"{code}.{infer_market(code)}"
    raise TickerMappingError(f"无法识别的证券代码格式: {symbol!r}")


def to_exchange(symbol: str) -> str:
    return normalize_symbol(symbol).split(".", 1)[1]
