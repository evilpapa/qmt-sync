"""DuckDB persistence with transactional, idempotent upserts."""

from __future__ import annotations

import uuid
from collections.abc import Collection
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd

SHANGHAI_TZ = "Asia/Shanghai"


def _to_shanghai_date(value: Any) -> date | None:
    if value is None or pd.isna(value):
        return None
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    try:
        ts = pd.Timestamp(value)
    except Exception:
        return None
    if pd.isna(ts):
        return None
    if ts.tzinfo is not None:
        ts = ts.tz_convert(SHANGHAI_TZ)
    return ts.date()


def _normalize_shanghai_dates(series: pd.Series) -> pd.Series:
    if isinstance(series.dtype, pd.DatetimeTZDtype):
        converted = series.dt.tz_convert(SHANGHAI_TZ)
        return converted.map(lambda v: None if pd.isna(v) else v.date())
    if pd.api.types.is_datetime64_any_dtype(series):
        return series.map(lambda v: None if pd.isna(v) else v.date())
    return series.map(_to_shanghai_date)


class DuckDBStore:
    name = "duckdb"

    def __init__(self, database: str | Path) -> None:
        try:
            import duckdb
        except ImportError as exc:  # pragma: no cover - dependency guard
            raise RuntimeError("请先执行 uv sync 安装 duckdb Python 包") from exc
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        self.connection = duckdb.connect(str(self.database))

    def close(self) -> None:
        self.connection.close()

    def initialize(self) -> None:
        schema_path = Path(__file__).with_name("schema.sql")
        self.connection.execute(schema_path.read_text(encoding="utf-8"))

    def latest_trade_date(self) -> date | None:
        row = self.connection.execute("SELECT max(trade_date) FROM daily_bars").fetchone()
        return row[0] if row else None

    def latest_bar_time(self, period: str = "1d") -> date | None:
        if period != "1d":
            raise ValueError("DuckDB 目标只支持 1d 日线")
        return self.latest_trade_date()

    def existing_sources(self) -> set[str]:
        rows = self.connection.execute(
            "SELECT DISTINCT source FROM daily_bars WHERE source IS NOT NULL AND trim(source) <> ''"
        ).fetchall()
        return {str(row[0]).strip() for row in rows if row and row[0] is not None and str(row[0]).strip()}

    def ensure_source_compatible(self, expected_sources: Collection[str]) -> None:
        allowed = {str(src).strip() for src in expected_sources if str(src).strip()}
        if not allowed:
            return
        foreign = sorted(self.existing_sources() - allowed)
        if foreign:
            raise ValueError(
                f"DuckDB 数据库 {self.database} 已包含其他来源历史数据 ({', '.join(foreign)})，"
                f"拒绝写入 {', '.join(sorted(allowed))} 以避免覆盖或混源；"
                "请改用独立的 --duckdb-dir 或 QMT_DUCKDB_DIR"
            )

    def upsert_instruments(self, frame: pd.DataFrame) -> None:
        if frame.empty:
            return
        now = pd.Timestamp.utcnow().tz_localize(None)
        values = frame.copy()
        values["first_seen_at"] = now
        values["last_seen_at"] = now
        values = values[["symbol", "market", "asset_type", "source_sectors", "first_seen_at", "last_seen_at"]]
        self.connection.register("_instrument_stage", values)
        try:
            self.connection.execute("BEGIN")
            self.connection.execute(
                """
                DELETE FROM instrument_master AS target
                USING _instrument_stage AS stage
                WHERE target.symbol = stage.symbol
                """
            )
            self.connection.execute("INSERT INTO instrument_master SELECT * FROM _instrument_stage")
            self.connection.execute("COMMIT")
        except Exception:
            self.connection.execute("ROLLBACK")
            raise
        finally:
            self.connection.unregister("_instrument_stage")

    def upsert_instrument_details(self, frame: pd.DataFrame) -> None:
        """Persist the raw QMT contract detail and normalized date fields."""
        if frame.empty:
            return
        now = pd.Timestamp.utcnow().tz_localize(None)
        values = frame.copy()
        if "fetched_at" not in values:
            values["fetched_at"] = now
        values["open_date"] = _normalize_shanghai_dates(values["open_date"])
        values["expire_date"] = _normalize_shanghai_dates(values["expire_date"])
        values = values[[
            "symbol", "asset_type", "market", "instrument_name", "open_date",
            "expire_date", "detail_json", "fetched_at",
        ]]
        self.connection.register("_instrument_detail_stage", values)
        try:
            self.connection.execute("BEGIN")
            self.connection.execute(
                """
                DELETE FROM instrument_details AS target
                USING _instrument_detail_stage AS stage
                WHERE target.symbol = stage.symbol
                """
            )
            self.connection.execute(
                """
                INSERT INTO instrument_details
                SELECT symbol, asset_type, market, instrument_name,
                       CAST(open_date AS DATE), CAST(expire_date AS DATE),
                       detail_json, fetched_at
                FROM _instrument_detail_stage
                """
            )
            self.connection.execute("COMMIT")
        except Exception:
            self.connection.execute("ROLLBACK")
            raise
        finally:
            self.connection.unregister("_instrument_detail_stage")

    def upsert_bars(self, frame: pd.DataFrame) -> int:
        """Backward-compatible daily-bar name used by older callers."""
        if "trade_date" in frame.columns and "bar_time" not in frame.columns:
            frame = frame.copy()
            frame["bar_time"] = frame.pop("trade_date")
        return self.write_bars(frame, period="1d")

    def write_bars(self, frame: pd.DataFrame, *, period: str = "1d") -> int:
        if period != "1d":
            raise ValueError("DuckDB 目标只支持 1d 日线，请将分钟/tick 写入 KDB-X")
        if frame.empty:
            return 0
        values = frame.copy()
        values["trade_date"] = _normalize_shanghai_dates(values.pop("bar_time"))
        values = values.dropna(subset=["trade_date"])
        if values.empty:
            return 0
        values = values.drop_duplicates(
            subset=["symbol", "trade_date", "dividend_type"],
            keep="last",
        ).reset_index(drop=True)
        incoming_sources = (
            {str(src).strip() for src in values["source"].dropna().unique() if str(src).strip()}
            if "source" in values.columns
            else set()
        )
        if len(incoming_sources) > 1:
            raise ValueError(
                f"单次写入包含多个不同数据源 ({', '.join(sorted(incoming_sources))})，拒绝混源写入"
            )
        self.ensure_source_compatible(incoming_sources)
        self.connection.register("_daily_stage", values)
        try:
            self.connection.execute("BEGIN")
            self.connection.execute(
                """
                DELETE FROM daily_bars AS target
                USING _daily_stage AS stage
                WHERE target.symbol = stage.symbol
                  AND target.trade_date = CAST(stage.trade_date AS DATE)
                  AND target.dividend_type = stage.dividend_type
                  AND target.source = stage.source
                """
            )
            self.connection.execute(
                """
                INSERT INTO daily_bars
                SELECT symbol, market, asset_type, CAST(trade_date AS DATE), open, high, low, close,
                       volume, amount, dividend_type, source, ingested_at
                FROM _daily_stage
                """
            )
            self.connection.execute("COMMIT")
        except Exception:
            self.connection.execute("ROLLBACK")
            raise
        finally:
            self.connection.unregister("_daily_stage")
        return len(values)

    def start_run(self, start_date: date | str, end_date: date | str, dividend_type: str) -> str:
        run_id = uuid.uuid4().hex
        self.connection.execute(
            """
            INSERT INTO sync_runs(run_id, started_at, status, start_date, end_date, dividend_type)
            VALUES (?, ?, 'running', ?, ?, ?)
            """,
            [run_id, pd.Timestamp.utcnow().tz_localize(None), start_date, end_date, dividend_type],
        )
        return run_id

    def finish_run(
        self,
        run_id: str,
        *,
        status: str,
        instrument_count: int,
        bar_count: int,
        error_count: int,
        message: str = "",
    ) -> None:
        self.connection.execute(
            """
            UPDATE sync_runs
            SET finished_at = ?, status = ?, instrument_count = ?, bar_count = ?,
                error_count = ?, message = ?
            WHERE run_id = ?
            """,
            [
                pd.Timestamp.utcnow().tz_localize(None), status, instrument_count,
                bar_count, error_count, message, run_id,
            ],
        )

    def record_errors(self, run_id: str, errors: list[dict[str, str]]) -> None:
        if not errors:
            return
        now = pd.Timestamp.utcnow().tz_localize(None)
        values = pd.DataFrame([
            {
                "run_id": run_id,
                "symbol": item.get("symbol", ""),
                "error_type": item.get("error_type", "unknown"),
                "error": item.get("error", ""),
                "created_at": now,
            }
            for item in errors
        ])
        self.connection.register("_error_stage", values)
        try:
            self.connection.execute("INSERT INTO sync_errors SELECT * FROM _error_stage")
        finally:
            self.connection.unregister("_error_stage")
