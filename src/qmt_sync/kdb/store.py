"""KDB-X target for minute and tick market data."""

from __future__ import annotations

from collections.abc import Collection
from pathlib import Path
from typing import Any

import pandas as pd

SHANGHAI_TZ = "Asia/Shanghai"

KDB_COLUMNS = [
    "symbol", "market", "asset_type", "period", "bar_time", "open", "high", "low", "close",
    "last", "volume", "amount", "bid", "ask", "bid_volume", "ask_volume", "dividend_type",
    "source", "ingested_at",
]


def _to_shanghai_naive_timestamp(value: Any) -> pd.Timestamp:
    if value is None or pd.isna(value):
        return pd.NaT
    try:
        ts = pd.Timestamp(value)
    except Exception:
        return pd.NaT
    if pd.isna(ts):
        return pd.NaT
    if ts.tzinfo is not None:
        ts = ts.tz_convert(SHANGHAI_TZ).tz_localize(None)
    return ts


def _normalize_shanghai_naive(series: pd.Series) -> pd.Series:
    if isinstance(series.dtype, pd.DatetimeTZDtype):
        return series.dt.tz_convert(SHANGHAI_TZ).dt.tz_localize(None)
    if pd.api.types.is_datetime64_any_dtype(series):
        return series
    return pd.Series(series.map(_to_shanghai_naive_timestamp), index=series.index, dtype="datetime64[ns]")


def _extract_source_names(raw: Any) -> set[str]:
    try:
        value = raw.py()
    except AttributeError:
        value = raw
    if value is None:
        return set()
    if isinstance(value, dict):
        items: list[Any] = []
        for entry in value.values():
            items.extend(_extract_source_names(entry))
        return set(items)
    if isinstance(value, pd.DataFrame):
        if value.empty:
            return set()
        return _extract_source_names(value.iloc[:, 0].tolist())
    if isinstance(value, pd.Series):
        return _extract_source_names(value.tolist())
    if isinstance(value, (bytes, bytearray)):
        text = value.decode("utf-8", errors="ignore").strip()
        return {text} if text else set()
    if isinstance(value, str):
        text = value.strip()
        return {text} if text else set()
    if isinstance(value, (list, tuple, set)):
        result: set[str] = set()
        for item in value:
            result.update(_extract_source_names(item))
        return result
    if pd.isna(value):
        return set()
    text = str(value).strip()
    return {text} if text else set()


class KdbStore:
    """Write shared synchronisation frames into a keyed KDB-X table."""

    name = "kdb"

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 5000,
        *,
        username: str = "",
        password: str = "",
        timeout: float = 30.0,
    ) -> None:
        try:
            import pykx as kx  # type: ignore[import-not-found]
        except ImportError as exc:  # pragma: no cover - dependency guard
            raise RuntimeError("KDB-X 目标需要 pykx，请先执行 uv sync") from exc
        self._kx = kx
        self.host = host
        self.port = port
        self.connection = kx.QConnection(
            host=host,
            port=port,
            username=username,
            password=password,
            timeout=timeout,
        )

    def initialize(self) -> None:
        schema_path = Path(__file__).with_name("schema.q")
        self.connection(schema_path.read_text(encoding="utf-8"))

    def close(self) -> None:
        close = getattr(self.connection, "close", None)
        if close is not None:
            close()

    def upsert_instruments(self, frame: pd.DataFrame) -> None:
        if frame.empty:
            return
        now = pd.Timestamp.utcnow().tz_localize(None)
        values = frame.copy()
        values["first_seen_at"] = now
        values["last_seen_at"] = now
        values = values[["symbol", "market", "asset_type", "source_sectors", "first_seen_at", "last_seen_at"]]
        self.connection(
            "{.q.set[`instrument_master; instrument_master upsert x]; 0b}",
            self._to_q_table(values),
        )

    def latest_bar_time(self, period: str = "1d") -> Any | None:
        result = self.connection("{max select bar_time from market_bars where period = x}", period)
        try:
            value = result.py()
        except AttributeError:
            value = result
        if isinstance(value, dict):
            value = next(iter(value.values()), None)
        if isinstance(value, pd.DataFrame):
            value = value.iloc[0, 0] if not value.empty else None
        elif isinstance(value, pd.Series):
            value = value.iloc[0] if not value.empty else None
        if isinstance(value, (list, tuple)):
            value = value[0] if value else None
        if pd.isna(value):
            return None
        return value

    def existing_sources(self, *, period: str | None = None) -> set[str]:
        if period is None:
            raw = self.connection("{exec distinct source from market_bars}")
        else:
            raw = self.connection("{exec distinct source from market_bars where period = x}", period)
        return _extract_source_names(raw)

    def ensure_source_compatible(
        self,
        expected_sources: Collection[str],
        *,
        period: str | None = None,
    ) -> None:
        allowed = {str(src).strip() for src in expected_sources if str(src).strip()}
        if not allowed:
            return
        foreign = sorted(self.existing_sources(period=period) - allowed)
        if foreign:
            scope = f"period={period}" if period is not None else "all"
            raise ValueError(
                f"KDB-X market_bars ({scope}) 已包含其他来源历史数据 ({', '.join(foreign)})，"
                f"拒绝写入 {', '.join(sorted(allowed))} 以避免覆盖或混源"
            )

    def write_bars(self, frame: pd.DataFrame, *, period: str = "1d") -> int:
        if frame.empty:
            return 0
        values = frame.copy()
        if "bar_time" not in values.columns:
            if "trade_date" not in values.columns:
                raise ValueError("KDB-X 行情数据缺少 bar_time")
            values["bar_time"] = values.pop("trade_date")
        values["period"] = period
        values["bar_time"] = _normalize_shanghai_naive(values["bar_time"])
        values = values.dropna(subset=["bar_time"])
        if values.empty:
            return 0
        for column in KDB_COLUMNS:
            if column not in values.columns:
                values[column] = float("nan") if column not in {"symbol", "market", "asset_type", "period", "dividend_type", "source"} else ""
        values = values.drop_duplicates(
            subset=["symbol", "period", "bar_time", "dividend_type"],
            keep="last",
        ).reset_index(drop=True)
        incoming_sources = {
            str(src).strip() for src in values["source"].dropna().unique() if str(src).strip()
        }
        if len(incoming_sources) > 1:
            raise ValueError(
                f"单次写入包含多个不同数据源 ({', '.join(sorted(incoming_sources))})，拒绝混源写入"
            )
        self.ensure_source_compatible(incoming_sources, period=period)
        values = values[KDB_COLUMNS]
        self.connection(
            "{.q.set[`market_bars; market_bars upsert x]; 0b}",
            self._to_q_table(values),
        )
        return len(values)

    def _to_q_table(self, frame: pd.DataFrame) -> Any:
        values = frame.copy()
        for column in ["bar_time", "first_seen_at", "last_seen_at", "ingested_at"]:
            if column in values.columns:
                values[column] = _normalize_shanghai_naive(values[column])
        return self._kx.toq(values)
