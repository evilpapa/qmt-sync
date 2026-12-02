"""连接 Big QMT，获取 000001.SZ 的全部历史日线并保存为 CSV 或 HDF5。

    uv run qmt-fetch-history
    uv run qmt-fetch-history --download-missing
    uv run qmt-fetch-history --output data/000001.SZ_history.h5
"""

from __future__ import annotations

import argparse
import sys
from contextlib import closing, nullcontext
from datetime import date
from pathlib import Path

import pandas as pd

from ..bridge import QmtBridgeClient
from ..errors import QmtSyncError
from ..ticker import normalize_symbol

DataSourceError = QmtSyncError

DEFAULT_SYMBOL = "000001.SZ"
DEFAULT_START = "19900101"
DEFAULT_OUTPUT = Path("data/000001.SZ_history.csv")
HDF5_SUFFIXES = {".h5", ".hdf5"}


def parse_date(value: str) -> str:
    """校验并返回 QMT 使用的 YYYYMMDD 日期字符串。"""
    try:
        parsed = date.fromisoformat(value) if "-" in value else date.fromisoformat(
            f"{value[:4]}-{value[4:6]}-{value[6:8]}"
        )
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"日期格式应为 YYYYMMDD 或 YYYY-MM-DD: {value}") from exc
    return parsed.strftime("%Y%m%d")


def fetch_history(
    symbol: str = DEFAULT_SYMBOL,
    *,
    start: str = DEFAULT_START,
    end: str | None = None,
    dividend_type: str = "none",
    download_missing: bool = False,
    timeout: float = 30.0,
    qmt: QmtBridgeClient | None = None,
) -> pd.DataFrame:
    """通过 Big QMT / xtdata 获取指定标的的全部日线历史数据。调用方传入的 qmt 由调用方关闭。"""
    qmt_symbol = normalize_symbol(symbol)
    client_scope = (
        closing(QmtBridgeClient(timeout=timeout)) if qmt is None
        else nullcontext(qmt)
    )
    with client_scope as client:
        result = client.daily_bars(
            [qmt_symbol],
            start,
            end or date.today().strftime("%Y%m%d"),
            dividend_type=dividend_type,
            download_missing=download_missing,
        )

    frame = result.get(qmt_symbol, pd.DataFrame()).copy()
    if frame.empty:
        raise DataSourceError(
            f"Big QMT 未返回 {qmt_symbol} 的历史数据；可确认代码/账号，或重试并增加 --download-missing"
        )
    return frame.sort_values("date").reset_index(drop=True)


def export_history(frame: pd.DataFrame, output: Path, output_format: str = "auto") -> str:
    """将历史数据导出为 CSV 或 HDF5，并返回实际使用的格式。"""
    selected_format = output_format
    if selected_format == "auto":
        selected_format = "hdf5" if output.suffix.lower() in HDF5_SUFFIXES else "csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    if selected_format == "csv":
        frame.to_csv(output, index=False)
        return selected_format
    if selected_format == "hdf5":
        try:
            import tables  # type: ignore[import-not-found]  # noqa: F401
        except ImportError as exc:
            raise DataSourceError("HDF5 导出需要 PyTables，请安装 qmt-sync[hdf5]") from exc
        frame.to_hdf(output, key="history", mode="w", format="table", data_columns=["date"])
        return selected_format
    raise DataSourceError(f"不支持的输出格式: {selected_format}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="使用 Big QMT 获取单只证券历史日线并导出 CSV/HDF5")
    parser.add_argument("--symbol", default=DEFAULT_SYMBOL, help="证券代码，默认 000001.SZ")
    parser.add_argument("--start", type=parse_date, default=DEFAULT_START, help="开始日期，默认 19900101")
    parser.add_argument("--end", type=parse_date, help="结束日期，默认今天")
    parser.add_argument("--dividend-type", choices=["none", "front", "back"], default="none", help="复权方式")
    parser.add_argument("--download-missing", action="store_true", help="缺失时触发 QMT 下载")
    parser.add_argument("--timeout", type=float, default=30.0, help="RPC 超时秒数")
    parser.add_argument("--format", choices=["auto", "csv", "hdf5"], default="auto", help="输出格式")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="输出文件路径")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        frame = fetch_history(
            args.symbol,
            start=args.start,
            end=args.end,
            dividend_type=args.dividend_type,
            download_missing=args.download_missing,
            timeout=args.timeout,
        )
        fmt = export_history(frame, args.output, output_format=args.format)
        print(f"已导出 {len(frame)} 条 ({fmt}) -> {args.output}")
        return 0
    except Exception as exc:
        print(f"获取历史日线失败：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
