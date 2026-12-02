"""Standalone Tushare Pro sync client (zero dependency on stock-backtrader-webapp)."""

from __future__ import annotations

import os
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd

from .bridge import DIVIDEND_MAP, SHANGHAI_TZ, _compact_date, _parse_datetime
from .errors import (
    BridgePermissionError,
    BridgeTimeoutError,
    BridgeUnavailableError,
)
from .ticker import normalize_symbol

_FUND_PREFIXES = ("15", "16", "18", "50", "51", "52", "56", "58")
_BAR_COLUMNS = [
    "bar_time", "open", "high", "low", "close", "last",
    "volume", "amount", "bid", "ask", "bid_volume", "ask_volume",
]
_FREQ_MAP = {
    "1d": "D",
    "1w": "W",
    "1mon": "M",
    "1m": "1min",
    "5m": "5min",
    "15m": "15min",
    "30m": "30min",
    "60m": "60min",
}


def _is_fund_code(symbol: str) -> bool:
    code = normalize_symbol(symbol).split(".", maxsplit=1)[0]
    return code.startswith(_FUND_PREFIXES)


def _as_frame(payload: Any) -> pd.DataFrame:
    if payload is None:
        return pd.DataFrame()
    if isinstance(payload, pd.DataFrame):
        return payload.copy()
    if isinstance(payload, (list, tuple, dict)):
        return pd.DataFrame(payload)
    raise ValueError(f"Tushare 返回了不支持的类型: {type(payload).__name__}")


def _date_ymd(value: date | datetime | str) -> str:
    return _compact_date(value)[:8]


def _minute_bound(value: date | datetime | str, *, is_end: bool) -> str:
    ts = pd.Timestamp(value)
    date_only = (
        (isinstance(value, str) and len(value.strip()) in (8, 10))
        or (isinstance(value, date) and not isinstance(value, datetime))
    )
    if date_only and is_end:
        ts = ts + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
    return ts.strftime("%Y-%m-%d %H:%M:%S")


class TushareSyncClient:
    """Direct Tushare Pro client matching the DuckDB/KDB-X sync interface."""

    def __init__(
        self,
        *,
        token: str | None = None,
        timeout: float = 30.0,
        pro_client: Any | None = None,
    ) -> None:
        self.token = (token if token is not None else os.getenv("TUSHARE_TOKEN", "")).strip()
        self.timeout = timeout
        self.pro = pro_client

    def close(self) -> None:
        return None

    def _api(self) -> Any:
        if self.pro is not None:
            return self.pro
        if not self.token:
            raise BridgeUnavailableError("Tushare 未配置 TUSHARE_TOKEN（或通过 --tushare-token / --account-id 传入）")
        try:
            import tushare as ts  # type: ignore[import-not-found]
        except ImportError as exc:  # pragma: no cover - optional extra guard
            raise BridgeUnavailableError("未安装 tushare，请执行 uv sync --extra tushare") from exc
        try:
            self.pro = ts.pro_api(self.token)
        except Exception as exc:  # pragma: no cover - runtime guard
            raise BridgeUnavailableError(f"Tushare 客户端初始化失败: {exc}") from exc
        return self.pro

    def _call(self, method: str, **kwargs: Any) -> pd.DataFrame:
        api = self._api()
        fn = getattr(api, method, None)
        if fn is None:
            raise BridgeUnavailableError(f"Tushare Pro 不支持接口 {method}")
        try:
            raw = fn(**kwargs)
        except (TimeoutError, ConnectionError) as exc:
            raise BridgeTimeoutError(f"Tushare {method} 请求超时/连接失败: {exc}") from exc
        except Exception as exc:
            message = str(exc)
            lowered = message.lower()
            if any(word in message for word in ("权限", "积分", "token", "授权")) or "permission" in lowered:
                raise BridgePermissionError(f"Tushare {method} 权限不足: {message}") from exc
            if any(word in message for word in ("参数", "字段", "接口不存在", "invalid", "not found")):
                raise ValueError(f"Tushare {method} 参数或字段错误: {message}") from exc
            raise BridgeUnavailableError(f"Tushare {method} 请求失败: {message}") from exc
        return _as_frame(raw)

    def sector_list(self, *, allow_fallback: bool = False) -> list[str]:
        return ["沪深A股", "北证A股", "沪深ETF", "沪深指数"]

    def stock_list_in_sector(self, sector_name: str) -> list[str]:
        if "ETF" in sector_name or "基金" in sector_name:
            frame = self._call("etf_basic", list_status="L")
            col = "ts_code" if "ts_code" in frame.columns else "code"
            if col not in frame.columns or frame.empty:
                return []
            return [normalize_symbol(item) for item in frame[col].dropna().astype(str).tolist()]
        if "指数" in sector_name:
            frame = self._call("index_basic")
            col = "ts_code" if "ts_code" in frame.columns else "code"
            if col not in frame.columns or frame.empty:
                return []
            return [normalize_symbol(item) for item in frame[col].dropna().astype(str).tolist()]
        frame = self._call("stock_basic", exchange="", list_status="L")
        col = "ts_code" if "ts_code" in frame.columns else "symbol"
        if col not in frame.columns or frame.empty:
            return []
        values = frame[col].dropna().astype(str).map(normalize_symbol)
        if "北证" in sector_name or "京市" in sector_name:
            values = values[values.str.endswith(".BJ")]
        elif "A股" in sector_name:
            values = values[~values.str.endswith(".BJ")]
        return values.tolist()

    def instrument_detail(self, symbol: str, *, is_detail: bool = True) -> dict[str, Any] | None:
        code = normalize_symbol(symbol)
        frame = self._call("stock_basic", ts_code=code)
        if frame.empty and _is_fund_code(code):
            frame = self._call("etf_basic", ts_code=code)
        if frame.empty:
            return None
        row = frame.iloc[0].to_dict()
        return {
            **row,
            "InstrumentName": row.get("name") or row.get("csname") or "",
            "OpenDate": row.get("list_date"),
            "ExpireDate": row.get("delist_date") or "99999999",
        }

    def market_bars(
        self,
        symbols: Sequence[str],
        start_date: date | str,
        end_date: date | str,
        *,
        period: str = "1d",
        dividend_type: str = "none",
        download_missing: bool = False,
    ) -> dict[str, pd.DataFrame]:
        if period == "tick":
            raise BridgeUnavailableError("Tushare 不支持 Tick 行情，请使用 --data-source qmt")
        div = DIVIDEND_MAP.get(dividend_type, dividend_type)
        if period != "1d" and div != "none":
            raise ValueError("Tushare 分钟行情仅支持未复权（none）")

        norm_symbols = [normalize_symbol(s) for s in symbols]
        result: dict[str, pd.DataFrame] = {s: pd.DataFrame() for s in norm_symbols}
        start_ymd, end_ymd = _date_ymd(start_date), _date_ymd(end_date)

        for symbol in norm_symbols:
            if period == "1d":
                raw = self._fetch_daily(symbol, start_ymd, end_ymd, div)
                vol_scale, amt_scale = 100.0, 1000.0
            else:
                freq = _FREQ_MAP.get(period)
                if freq is None:
                    raise ValueError(f"Tushare 不支持周期: {period}")
                raw = self._call(
                    "stk_mins",
                    ts_code=symbol,
                    freq=freq,
                    start_date=_minute_bound(start_date, is_end=False),
                    end_date=_minute_bound(end_date, is_end=True),
                )
                if len(raw) >= 8000:
                    raise ValueError("Tushare stk_mins 可能达到 8000 行上限，请缩短请求时间范围")
                vol_scale, amt_scale = 1.0, 1.0

            if raw.empty:
                continue
            frame = raw.rename(columns={
                "trade_date": "bar_time",
                "trade_time": "bar_time",
                "date": "bar_time",
                "datetime": "bar_time",
                "time": "bar_time",
                "vol": "volume",
            }).copy()
            if "bar_time" not in frame.columns:
                continue
            frame["bar_time"] = (
                _parse_datetime(frame["bar_time"], SHANGHAI_TZ)
                .dt.tz_convert(SHANGHAI_TZ)
                .dt.tz_localize(None)
            )
            for col in ("open", "high", "low", "close", "last", "volume", "amount", "bid", "ask", "bid_volume", "ask_volume"):
                if col not in frame.columns:
                    frame[col] = np.nan
                frame[col] = pd.to_numeric(frame[col], errors="coerce")
            frame["volume"] = frame["volume"] * vol_scale
            frame["amount"] = frame["amount"] * amt_scale
            sub = (
                frame[_BAR_COLUMNS]
                .dropna(subset=["bar_time"])
                .sort_values("bar_time", kind="mergesort")
                .drop_duplicates(subset=["bar_time"], keep="last")
                .reset_index(drop=True)
            )
            sub.attrs["source"] = "tushare"
            result[symbol] = sub
        return result

    def _fetch_daily(self, symbol: str, start_ymd: str, end_ymd: str, div: str) -> pd.DataFrame:
        if _is_fund_code(symbol):
            daily = self._call("fund_daily", ts_code=symbol, start_date=start_ymd, end_date=end_ymd)
            if div == "none" or daily.empty:
                return daily
            factors = self._call("fund_adj", ts_code=symbol, start_date=start_ymd, end_date=end_ymd)
            return self._apply_adj_factor(daily, factors, div)
        daily = self._call("daily", ts_code=symbol, start_date=start_ymd, end_date=end_ymd)
        if div == "none" or daily.empty:
            return daily
        factors = self._call("adj_factor", ts_code=symbol, start_date=start_ymd, end_date=end_ymd)
        return self._apply_adj_factor(daily, factors, div)

    @staticmethod
    def _apply_adj_factor(daily: pd.DataFrame, factors: pd.DataFrame, div: str) -> pd.DataFrame:
        if factors.empty:
            return daily
        if "trade_date" not in daily.columns or "trade_date" not in factors.columns or "adj_factor" not in factors.columns:
            raise ValueError("Tushare 复权因子缺少 trade_date/adj_factor 字段")
        merged = daily.merge(factors[["trade_date", "adj_factor"]], on="trade_date", how="left")
        merged["adj_factor"] = pd.to_numeric(merged["adj_factor"], errors="coerce")
        ordered = merged.sort_values("trade_date", kind="mergesort")
        valid_factors = ordered["adj_factor"].dropna()
        if valid_factors.empty:
            return daily
        latest_factor = float(valid_factors.iloc[-1])
        factor = merged["adj_factor"]
        for col in ("open", "high", "low", "close", "pre_close"):
            if col in merged.columns:
                values = pd.to_numeric(merged[col], errors="coerce")
                merged[col] = values * factor if div == "back" else values * factor / latest_factor
        return merged
