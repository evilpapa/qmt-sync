"""Configuration and universe defaults for the market-data synchroniser."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


DEFAULT_SECTOR_MAP: dict[str, list[str]] = {
    "stock": ["沪深A股", "北证A股"],
    "index": ["沪深指数"],
    "fund": ["沪深基金"],
    "bond": ["沪深债券"],
    "repo": ["沪深回购"],
    "warrant": ["沪深权证"],
    "etf": ["沪深ETF"],
}


@dataclass(frozen=True)
class SyncConfig:
    """Runtime settings for QMT/Tushare sync and local DuckDB/KDB-X storage."""

    data_source: str = "qmt"
    tushare_token: str | None = field(default=None, repr=False)
    timeout: float = 30.0
    batch_size: int = 100
    duckdb_dir: Path = Path("data/qmt")
    kdb_host: str = "127.0.0.1"
    kdb_port: int = 5000
    kdb_username: str = ""
    kdb_password: str = ""
    qmt_start_date: str = "20000101"
    overlap_days: int = 7
    dividend_type: str = "none"
    sector_map: dict[str, list[str]] = field(default_factory=lambda: {
        key: list(value) for key, value in DEFAULT_SECTOR_MAP.items()
    })

    @property
    def expected_source_name(self) -> str:
        return "tushare" if self.data_source == "tushare" else "xtquant"

    @classmethod
    def from_env(
        cls,
        *,
        data_source: str | None = None,
        duckdb_dir: str | Path | None = None,
        tushare_token: str | None = None,
        sector_map: dict[str, list[str]] | None = None,
    ) -> "SyncConfig":
        selected = (data_source or os.getenv("SYNC_DATA_SOURCE") or "qmt").strip().lower()
        if selected not in {"qmt", "tushare"}:
            raise ValueError(f"不支持的数据源: {selected}，可选 qmt 或 tushare")
        if selected == "tushare":
            configured_dir = duckdb_dir or os.getenv("TUSHARE_DUCKDB_DIR") or os.getenv("DUCKDB_DIR") or "data/tushare"
            timeout = float(os.getenv("TUSHARE_TIMEOUT_SECONDS", "30"))
            batch_size = max(1, int(os.getenv("TUSHARE_SYNC_BATCH_SIZE", "100")))
            start_date = os.getenv("TUSHARE_SYNC_START_DATE", "20000101")
            overlap_days = max(0, int(os.getenv("TUSHARE_SYNC_OVERLAP_DAYS", "7")))
            dividend_type = os.getenv("TUSHARE_SYNC_DIVIDEND_TYPE", "none")
        else:
            configured_dir = duckdb_dir or os.getenv("QMT_DUCKDB_DIR", "data/qmt")
            timeout = float(os.getenv("QMT_TIMEOUT_SECONDS", "30"))
            batch_size = max(1, int(os.getenv("QMT_SYNC_BATCH_SIZE", "100")))
            start_date = os.getenv("QMT_SYNC_START_DATE", "20000101")
            overlap_days = max(0, int(os.getenv("QMT_SYNC_OVERLAP_DAYS", "7")))
            dividend_type = os.getenv("QMT_SYNC_DIVIDEND_TYPE", "none")
        return cls(
            data_source=selected,
            tushare_token=tushare_token,
            timeout=timeout,
            batch_size=batch_size,
            duckdb_dir=Path(configured_dir),
            kdb_host=os.getenv("KDB_HOST", "127.0.0.1"),
            kdb_port=int(os.getenv("KDB_PORT", "5000")),
            kdb_username=os.getenv("KDB_USERNAME", ""),
            kdb_password=os.getenv("KDB_PASSWORD", ""),
            qmt_start_date=start_date,
            overlap_days=overlap_days,
            dividend_type=dividend_type,
            sector_map=sector_map or {
                key: list(value) for key, value in DEFAULT_SECTOR_MAP.items()
            },
        )

    def database_path(self, asset_type: str) -> Path:
        """Return the split database path for one configured asset type."""
        name = str(asset_type).strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
            raise ValueError(f"非法资产类型，不能用作数据库文件名: {asset_type}")
        return self.duckdb_dir / f"{name}.duckdb"


def load_sector_map(path: str | Path | None) -> dict[str, list[str]]:
    """Load the authoritative YAML asset-group mapping."""
    if path is None:
        return {key: list(value) for key, value in DEFAULT_SECTOR_MAP.items()}

    import yaml

    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"板块配置不存在: {config_path}")
    payload: Any = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    groups = payload.get("asset_groups", payload) if isinstance(payload, dict) else {}
    result: dict[str, list[str]] = {}
    for asset_type, sectors in groups.items():
        if isinstance(sectors, str):
            sectors = [sectors]
        if not isinstance(sectors, list) or not all(isinstance(item, str) for item in sectors):
            raise ValueError(f"asset_groups.{asset_type} 必须是字符串列表")
        result[str(asset_type)] = list(dict.fromkeys(sectors))
    return result
