"""Direct Big QMT / XtQuant xtdata client for standalone data synchronisation."""

from __future__ import annotations

import inspect
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd

from .errors import (
    BridgeCapacityError,
    BridgePermissionError,
    BridgeTimeoutError,
    BridgeUnavailableError,
    DataValidationError,
)
from .ticker import normalize_symbol

SHANGHAI_TZ = "Asia/Shanghai"
PRICE_FIELDS = ("open", "high", "low", "close")
VALUE_FIELDS = (*PRICE_FIELDS, "volume", "amount")
TICK_FIELDS = ("lastPrice", "volume", "amount", "bidPrice", "askPrice", "bidVol", "askVol")
TICK_ALIASES = {
    "bid": "bidPrice",
    "ask": "askPrice",
    "bid_volume": "bidVol",
    "ask_volume": "askVol",
}
DIVIDEND_MAP = {
    "none": "none",
    "front": "front",
    "qfq": "front",
    "back": "back",
    "hfq": "back",
}


def _compact_date(value: date | datetime | pd.Timestamp | str | None) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y%m%d%H%M%S")
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    text = str(value).strip()
    if text.isdigit() and len(text) in (8, 14):
        return text
    parsed = pd.Timestamp(text)
    if parsed.hour or parsed.minute or parsed.second:
        return parsed.strftime("%Y%m%d%H%M%S")
    return parsed.strftime("%Y%m%d")


def _first_book_level(value: Any) -> Any:
    if isinstance(value, (list, tuple, np.ndarray)):
        return next(iter(value), np.nan)
    return value


def _parse_datetime(series: pd.Series, tz: str = SHANGHAI_TZ) -> pd.Series:
    if pd.api.types.is_datetime64_any_dtype(series):
        if series.dt.tz is None:
            return series.dt.tz_localize(tz)
        return series.dt.tz_convert(tz)

    def _convert(value: Any) -> pd.Timestamp:
        if pd.isna(value):
            return pd.NaT
        if isinstance(value, pd.Timestamp):
            return value.tz_localize(tz) if value.tzinfo is None else value.tz_convert(tz)
        if isinstance(value, (int, float, np.integer, np.floating)):
            ival = int(value)
            text = str(ival)
            if len(text) == 8:
                return pd.Timestamp(datetime.strptime(text, "%Y%m%d"), tz=tz)
            if len(text) == 14:
                return pd.Timestamp(datetime.strptime(text, "%Y%m%d%H%M%S"), tz=tz)
            if ival >= 10**11:
                return pd.Timestamp(ival, unit="ms", tz="UTC").tz_convert(tz)
            return pd.Timestamp(ival, unit="s", tz="UTC").tz_convert(tz)
        text = str(value).strip()
        if text.endswith(".0") and text[:-2].isdigit():
            text = text[:-2]
        if text.isdigit():
            if len(text) == 8:
                return pd.Timestamp(datetime.strptime(text, "%Y%m%d"), tz=tz)
            if len(text) == 14:
                return pd.Timestamp(datetime.strptime(text, "%Y%m%d%H%M%S"), tz=tz)
            ival = int(text)
            if ival >= 10**11:
                return pd.Timestamp(ival, unit="ms", tz="UTC").tz_convert(tz)
            return pd.Timestamp(ival, unit="s", tz="UTC").tz_convert(tz)
        ts = pd.Timestamp(text)
        return ts.tz_localize(tz) if ts.tzinfo is None else ts.tz_convert(tz)

    converted = series.map(_convert)
    return pd.DatetimeIndex(converted).tz_convert(tz).to_series(index=series.index)


def _as_frame(payload: Any) -> pd.DataFrame:
    if isinstance(payload, pd.DataFrame):
        return payload.copy()
    if isinstance(payload, dict) and payload.get("__bigqmt_type__") == "DataFrame":
        records = payload.get("records")
        return pd.DataFrame(records) if records is not None else pd.DataFrame()
    if isinstance(payload, (list, tuple)):
        return pd.DataFrame(payload)
    if isinstance(payload, dict):
        return pd.DataFrame(payload)
    return pd.DataFrame()


def _market_payload_to_frame(payload: Any, symbols: Sequence[str]) -> pd.DataFrame:
    if not payload or not isinstance(payload, dict):
        return pd.DataFrame()
    if payload.get("__bigqmt_type__") == "DataFrame":
        frame = _as_frame(payload)
        if not frame.empty and "symbol" not in frame.columns and len(symbols) == 1:
            frame["symbol"] = symbols[0]
        return frame

    # Field-oriented dict ({field: DataFrame(index=symbols, columns=times)})
    first_val = next(iter(payload.values()), None)
    if (
        isinstance(first_val, pd.DataFrame)
        and not any(key in symbols for key in payload)
        and set(payload).intersection({"open", "high", "low", "close", "volume", "lastPrice"})
    ):
        frames: list[pd.DataFrame] = []
        for symbol in symbols:
            cols: dict[str, pd.Series] = {}
            for field, table in payload.items():
                if isinstance(table, pd.DataFrame) and symbol in table.index:
                    cols[field] = table.loc[symbol]
            if cols:
                part = pd.DataFrame(cols)
                part["time"] = part.index
                part["symbol"] = symbol
                frames.append(part.reset_index(drop=True))
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    # Symbol-oriented dict ({symbol: DataFrame | list[dict]})
    frames = []
    for symbol, raw in payload.items():
        part = _as_frame(raw)
        if part.empty:
            continue
        if "time" not in part.columns and "datetime" not in part.columns and "date" not in part.columns:
            part["time"] = part.index
        part["symbol"] = symbol
        frames.append(part.reset_index(drop=True))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _validate_ohlc(frame: pd.DataFrame) -> None:
    if frame.empty:
        return
    if not all(col in frame.columns for col in PRICE_FIELDS):
        return
    o = frame["open"]
    h = frame["high"]
    l = frame["low"]
    c = frame["close"]
    valid = o.notna() & h.notna() & l.notna() & c.notna()
    if not valid.any():
        return
    bad = valid & ((h < o) | (h < c) | (l > o) | (l > c) | (l > h))
    if bad.any():
        raise DataValidationError("QMT 行情包含非法 OHLC 关系")


class QmtBridgeClient:
    """Direct Big QMT / XtQuant client with postclose archival and general sync methods."""

    def __init__(
        self,
        xtdata_client: Any | None = None,
        *,
        require_bridge: bool = False,
        timeout: float = 30.0,
        minute_volume_factor: float = 100.0,
        postclose_daily_volume_factor: float = 100.0,
    ) -> None:
        self.xtdata = xtdata_client
        self.require_bridge = require_bridge
        self.timeout = timeout
        self.minute_volume_factor = minute_volume_factor
        self.postclose_daily_volume_factor = postclose_daily_volume_factor

    def _api(self) -> Any:
        if self.xtdata is not None:
            return self.xtdata
        try:
            from bigqmt_signal_trader.xtquant_compat import xtdata  # type: ignore
        except ImportError as bridge_error:
            if self.require_bridge:
                raise BridgeUnavailableError("未安装 Big QMT 桥接客户端 bigqmt-adapter") from bridge_error
            try:
                from xtquant import xtdata  # type: ignore
            except ImportError as exc:  # pragma: no cover - deployment guard
                raise BridgeUnavailableError("未安装 bigqmt-adapter，且找不到官方 xtquant.xtdata") from exc
        self.xtdata = xtdata
        return xtdata

    def close(self) -> None:
        return None

    # ------------------------------------------------------------------ Postclose archival API
    def trade_calendar(self, start: date, end: date, *, exchange: str = "SH") -> pd.DataFrame:
        api = self._api()
        getter = getattr(api, "get_trading_calendar", None) or getattr(api, "get_trading_dates")
        if getter is None:
            raise BridgeUnavailableError("QMT 客户端缺少交易日历接口")
        values = getter(exchange, _compact_date(start), _compact_date(end))
        if not values:
            return pd.DataFrame(columns=["exchange", "trade_date", "is_open"])
        frame = pd.DataFrame({"exchange": exchange, "trade_date": list(values), "is_open": 1})
        frame["trade_date"] = _parse_datetime(frame["trade_date"], SHANGHAI_TZ)
        return frame

    def sector_members(self, sector_name: str, *, as_of: datetime | None = None) -> list[str]:
        api = self._api()
        getter = getattr(api, "get_stock_list_in_sector", None)
        if getter is None:
            raise BridgeUnavailableError("QMT 未提供板块成分查询")
        if as_of is not None:
            point = pd.Timestamp(as_of)
            if point.tzinfo is None:
                point = point.tz_localize(SHANGHAI_TZ)
            values = getter(sector_name, real_timetag=int(point.timestamp() * 1000))
        else:
            values = getter(sector_name)
        return list(values or [])

    def fetch_postclose_bars(
        self,
        day: date,
        symbols: Sequence[str],
        *,
        period: str,
        download: bool = False,
        fill: bool = False,
    ) -> pd.DataFrame:
        """Fetch raw unadjusted postclose 1m or 1d bars with strict bridge checks."""
        api = self._api()
        norm_symbols = [normalize_symbol(s) for s in symbols]
        day_str = day.strftime("%Y%m%d")
        if period == "1m":
            start, end = f"{day_str}093000", f"{day_str}160000"
            fields = ["time", *VALUE_FIELDS]
        else:
            start, end = day_str, day_str
            fields = ["time", *VALUE_FIELDS, "suspendFlag"]

        if download and norm_symbols:
            try:
                accepted = api.call_method(
                    "download_history_data2",
                    stock_list=norm_symbols,
                    period=period,
                    start_time=start,
                    end_time=end,
                    incrementally=False,
                )
                if not accepted:
                    raise BridgeUnavailableError("QMT 端未受理历史行情下载")
            except BridgeUnavailableError:
                raise
            except Exception as exc:
                raise BridgeUnavailableError(f"QMT 桥接端下载 {period} 失败: {exc}") from exc

        kwargs: dict[str, Any] = {
            "field_list": fields,
            "stock_list": norm_symbols,
            "period": period,
            "start_time": start,
            "end_time": end,
            "count": -1,
            "dividend_type": "none",
            "fill_data": bool(fill),
        }
        frame = self._read_history(api, kwargs, postclose=True)
        if frame.empty:
            return pd.DataFrame(columns=["symbol", "datetime", *VALUE_FIELDS])

        frame = frame.rename(columns={
            "ts_code": "symbol", "code": "symbol", "ticker": "symbol",
            "trade_date": "datetime", "trade_time": "datetime", "date": "datetime", "time": "datetime",
            "vol": "volume", "lastPrice": "close",
        })
        frame["symbol"] = frame["symbol"].map(normalize_symbol)
        if "datetime" not in frame.columns:
            raise DataValidationError("QMT 行情缺少时间字段")
        frame["datetime"] = _parse_datetime(frame["datetime"], SHANGHAI_TZ)

        vol_factor = self.minute_volume_factor if period == "1m" else self.postclose_daily_volume_factor
        for col in PRICE_FIELDS:
            frame[col] = pd.to_numeric(frame.get(col, pd.NA), errors="coerce")
        frame["volume"] = pd.to_numeric(frame.get("volume", pd.NA), errors="coerce") * vol_factor
        frame["amount"] = pd.to_numeric(frame.get("amount", pd.NA), errors="coerce")

        keys = ["symbol", "datetime"]
        if frame.duplicated(keys).any():
            raise DataValidationError("xtquant 返回重复行情主键")
        frame = frame.sort_values(keys).reset_index(drop=True)
        _validate_ohlc(frame)

        out = frame[["symbol", "datetime", *VALUE_FIELDS]].copy()
        if "suspendFlag" in frame.columns:
            suspended = pd.to_numeric(frame["suspendFlag"], errors="coerce").eq(1)
            out.attrs["zero_trade_symbols"] = sorted(
                frame.loc[suspended & frame["volume"].eq(0) & frame["amount"].eq(0), "symbol"].unique()
            )
        return out

    # ------------------------------------------------------------------ General sync & tutor API
    def sector_list(self, *, allow_fallback: bool = False) -> list[str]:
        api = self._api()
        getter = getattr(api, "get_sector_list", None)
        if getter is None:
            raise BridgeUnavailableError("QMT 未提供板块列表查询")
        params = _callable_params(getter)
        accepts_fallback = "allow_fallback" in params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
        )
        values = getter(allow_fallback=allow_fallback) if accepts_fallback else getter()
        return [str(item) for item in (values or [])]

    def stock_list_in_sector(self, sector_name: str) -> list[str]:
        return self.sector_members(sector_name)

    def instrument_detail(self, symbol: str, *, is_detail: bool = True) -> dict[str, Any] | None:
        api = self._api()
        code = normalize_symbol(symbol)
        try:
            detail = api.get_instrument_detail(code, is_detail)
        except TypeError:
            detail = api.get_instrument_detail(code)
        return detail if isinstance(detail, dict) else None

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
        api = self._api()
        norm_symbols = [normalize_symbol(s) for s in symbols]
        start, end = _compact_date(start_date), _compact_date(end_date)
        div = DIVIDEND_MAP.get(dividend_type, dividend_type)
        is_tick = period == "tick"
        fields = ["time", *TICK_FIELDS] if is_tick else ["open", "high", "low", "close", "volume", "amount", "preClose"]
        kwargs: dict[str, Any] = {
            "field_list": fields,
            "stock_list": norm_symbols,
            "period": period,
            "start_time": start,
            "end_time": end,
            "count": -1,
            "dividend_type": div,
            "fill_data": True,
        }
        frame = self._read_history(api, kwargs, postclose=False)
        if download_missing:
            returned = set(frame["symbol"]) if (not frame.empty and "symbol" in frame.columns) else set()
            missing = [s for s in norm_symbols if s not in returned]
            if missing:
                self._download_history(api, missing, period, start, end)
                recovered = self._read_history(api, kwargs | {"stock_list": missing}, postclose=False)
                if not recovered.empty:
                    frame = recovered if frame.empty else pd.concat([frame, recovered], ignore_index=True)

        result: dict[str, pd.DataFrame] = {s: pd.DataFrame() for s in norm_symbols}
        if frame.empty:
            return result

        if is_tick:
            for alias, native in TICK_ALIASES.items():
                values = frame.get(alias, frame.get(native))
                frame[alias] = np.nan if values is None else pd.to_numeric(
                    values.map(_first_book_level), errors="coerce"
                )
            if "last" not in frame.columns:
                frame["last"] = pd.to_numeric(frame.get("lastPrice", np.nan), errors="coerce")
            if "close" not in frame.columns:
                frame["close"] = np.nan
        else:
            if "last" not in frame.columns:
                frame["last"] = np.nan
            for alias in TICK_ALIASES:
                if alias not in frame.columns:
                    frame[alias] = np.nan

        frame = frame.rename(columns={
            "ts_code": "symbol", "code": "symbol", "ticker": "symbol",
            "trade_date": "bar_time", "trade_time": "bar_time", "date": "bar_time", "time": "bar_time",
            "vol": "volume",
        })
        frame["symbol"] = frame["symbol"].map(normalize_symbol)
        frame["bar_time"] = _parse_datetime(frame["bar_time"], SHANGHAI_TZ).dt.tz_convert(SHANGHAI_TZ).dt.tz_localize(None)
        for col in ("open", "high", "low", "close", "last", "volume", "amount", "bid", "ask", "bid_volume", "ask_volume"):
            if col not in frame.columns:
                frame[col] = np.nan
            frame[col] = pd.to_numeric(frame[col], errors="coerce")
        if period != "1d" and not is_tick:
            frame["volume"] = frame["volume"] * self.minute_volume_factor

        cols = [
            "bar_time", "open", "high", "low", "close", "last",
            "volume", "amount", "bid", "ask", "bid_volume", "ask_volume",
        ]
        for symbol, group in frame.groupby("symbol", sort=False):
            sub = (
                group[cols]
                .sort_values("bar_time", kind="mergesort")
                .drop_duplicates(subset=["bar_time"], keep="last")
                .reset_index(drop=True)
            )
            sub.attrs["source"] = "xtquant"
            result[str(symbol)] = sub
        return result

    def daily_bars(
        self,
        symbols: Sequence[str],
        start_date: date | str,
        end_date: date | str,
        *,
        dividend_type: str = "none",
        download_missing: bool = False,
    ) -> dict[str, pd.DataFrame]:
        bars = self.market_bars(
            symbols,
            start_date,
            end_date,
            period="1d",
            dividend_type=dividend_type,
            download_missing=download_missing,
        )
        out: dict[str, pd.DataFrame] = {}
        for symbol, frame in bars.items():
            if frame.empty:
                continue
            part = frame[["bar_time", "open", "high", "low", "close", "volume", "amount"]].rename(
                columns={"bar_time": "date"}
            )
            part.attrs["source"] = frame.attrs.get("source", "xtquant")
            out[symbol] = part
        return out

    def local_data(self, **params: Any) -> Any:
        api = self._api()
        getter = getattr(api, "get_local_data", None)
        if getter is None:
            raise BridgeUnavailableError("QMT 未提供 get_local_data 接口")
        return getter(**params)

    # ------------------------------------------------------------------ Internals
    @staticmethod
    def _download_history(api: Any, symbols: list[str], period: str, start: str, end: str) -> None:
        downloader = getattr(api, "download_history_data2", None)
        if downloader is None:
            raise BridgeUnavailableError("QMT 未提供历史行情批量下载")
        try:
            downloader(stock_list=symbols, period=period, start_time=start, end_time=end)
        except (TimeoutError, ConnectionError) as exc:
            raise BridgeTimeoutError(f"QMT 下载历史数据失败: {exc}") from exc

    @staticmethod
    def _read_history(api: Any, kwargs: dict[str, Any], *, postclose: bool) -> pd.DataFrame:
        symbols = kwargs["stock_list"]
        call_kwargs = dict(kwargs)
        try:
            getter = getattr(api, "get_market_data_ex", None) or getattr(api, "get_market_data")
            params = _callable_params(getter)
            if "subscribe" in params:
                call_kwargs["subscribe"] = False
            if postclose:
                if "subscribe" not in params:
                    raise BridgeUnavailableError("QMT 桥接行情 Adapter 缺少 subscribe=False 支持")
                for opt in ("use_formula", "heal", "backfill_pre_close"):
                    if opt in params:
                        call_kwargs[opt] = False
                if "timeout_seconds" in params:
                    call_kwargs["timeout_seconds"] = 60
            payload = getter(**call_kwargs)
        except BridgeUnavailableError:
            raise
        except (TimeoutError, ConnectionError) as exc:
            raise BridgeTimeoutError(f"QMT 历史行情请求失败: {exc}") from exc
        except PermissionError as exc:
            raise BridgePermissionError(f"QMT 行情权限不足: {exc}") from exc
        except Exception as exc:
            if postclose and (
                isinstance(exc, MemoryError)
                or str(exc).startswith(("MemoryError:", "std::bad_alloc", "bad allocation"))
            ):
                raise BridgeCapacityError(
                    f"QMT 读取 {call_kwargs['period']} 资源不足，共 {len(symbols)} 只: {exc}"
                ) from exc
            raise BridgeUnavailableError(f"QMT 历史行情请求失败: {exc}") from exc

        frame = _market_payload_to_frame(payload, symbols)
        if not frame.empty and "symbol" in frame.columns:
            allowed = set(symbols)
            frame = frame[frame["symbol"].astype(str).isin(allowed)].copy()
        return frame


def _callable_params(fn: Any) -> dict[str, inspect.Parameter]:
    try:
        return dict(inspect.signature(fn).parameters)
    except (TypeError, ValueError):
        return {}
