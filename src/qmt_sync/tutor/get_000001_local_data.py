"""使用 ``xtdata.get_local_data`` 读取 Big QMT 本地缓存行情（不触发下载）。

    uv run qmt-local-data
    uv run qmt-local-data --output data/000001.SZ_local_data.json
"""

from __future__ import annotations

import argparse
import json
import sys
from contextlib import closing
from datetime import date
from pathlib import Path
from typing import Any

from ..bridge import QmtBridgeClient
from ..errors import QmtSyncError
from ..ticker import normalize_symbol
from .fetch_000001_history import parse_date

DataSourceError = QmtSyncError
DEFAULT_SYMBOL = "000001.SZ"
DEFAULT_FIELDS = ["open", "high", "low", "close", "volume", "amount"]
DEFAULT_START = "19900101"


def get_local_data(
    symbol: str = DEFAULT_SYMBOL,
    *,
    fields: list[str] | None = None,
    period: str = "1d",
    start: str = DEFAULT_START,
    end: str | None = None,
    count: int = -1,
    dividend_type: str = "none",
    fill_data: bool = False,
    data_dir: str | None = None,
    timeout: float = 30.0,
    xtdata_client: Any | None = None,
) -> dict[str, Any]:
    """通过 ``xtdata.get_local_data`` 返回本地缓存行情。"""
    qmt_symbol = normalize_symbol(symbol)
    params: dict[str, Any] = {
        "field_list": fields or DEFAULT_FIELDS,
        "stock_list": [qmt_symbol],
        "period": period,
        "start_time": start,
        "end_time": end or date.today().strftime("%Y%m%d"),
        "count": count,
        "dividend_type": dividend_type,
        "fill_data": fill_data,
    }
    if data_dir:
        params["data_dir"] = data_dir

    try:
        with closing(QmtBridgeClient(timeout=timeout, xtdata_client=xtdata_client)) as client:
            data = client.local_data(**params)
    except Exception as exc:
        raise DataSourceError(f"QMT get_local_data 请求失败: {exc}") from exc
    if data is None or (isinstance(data, (dict, list, tuple, set)) and not data):
        raise DataSourceError(f"本地缓存没有返回 {qmt_symbol} 的数据")
    return {"stock_code": qmt_symbol, "params": params, "data": data}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="使用 Big QMT get_local_data 读取本地缓存行情")
    parser.add_argument("--symbol", default=DEFAULT_SYMBOL, help="证券代码，默认 000001.SZ")
    parser.add_argument("--fields", default=",".join(DEFAULT_FIELDS), help="字段列表，逗号分隔")
    parser.add_argument("--period", default="1d", help="周期，如 1d、1m、5m、tick")
    parser.add_argument("--start", type=parse_date, default=DEFAULT_START, help="开始日期，默认 19900101")
    parser.add_argument("--end", type=parse_date, help="结束日期，默认今天")
    parser.add_argument("--count", type=int, default=-1, help="返回数量，-1 表示全部")
    parser.add_argument("--dividend-type", choices=["none", "front", "back"], default="none", help="复权方式")
    parser.add_argument("--fill-data", action="store_true", help="填充缺失行情")
    parser.add_argument("--data-dir", help="QMT userdata_mini 目录；默认使用 QMT 配置")
    parser.add_argument("--timeout", type=float, default=30.0, help="RPC 超时秒数")
    parser.add_argument("--output", type=Path, help="可选 JSON 输出路径")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        payload = get_local_data(
            args.symbol,
            fields=[field.strip() for field in args.fields.split(",") if field.strip()],
            period=args.period,
            start=args.start,
            end=args.end,
            count=args.count,
            dividend_type=args.dividend_type,
            fill_data=args.fill_data,
            data_dir=args.data_dir,
            timeout=args.timeout,
        )
        text = json.dumps(payload, ensure_ascii=False, indent=2, default=str)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(text + "\n", encoding="utf-8")
            print(f"已保存：{args.output}")
        else:
            print(text)
        return 0
    except Exception as exc:
        print(f"读取本地行情失败：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
