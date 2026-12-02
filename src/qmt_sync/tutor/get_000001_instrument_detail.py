"""使用 Big QMT ``get_instrument_detail`` 查询单只证券合约概况。

    uv run qmt-instrument-detail
    uv run qmt-instrument-detail --symbol 600000.SH --brief
"""

from __future__ import annotations

import argparse
import json
import sys
from contextlib import closing
from pathlib import Path
from typing import Any

from ..bridge import QmtBridgeClient
from ..errors import QmtSyncError
from ..ticker import normalize_symbol

DataSourceError = QmtSyncError
DEFAULT_SYMBOL = "000001.SZ"


def fetch_instrument_detail(
    symbol: str = DEFAULT_SYMBOL,
    *,
    is_detail: bool = True,
    timeout: float = 30.0,
    xtdata_client: Any | None = None,
) -> dict[str, Any]:
    """通过兼容 ``xtdata.get_instrument_detail`` 获取合约概况。"""
    qmt_symbol = normalize_symbol(symbol)
    try:
        with closing(QmtBridgeClient(timeout=timeout, xtdata_client=xtdata_client)) as client:
            detail = client.instrument_detail(qmt_symbol, is_detail=is_detail)
    except Exception as exc:
        raise DataSourceError(f"QMT get_instrument_detail 请求失败: {exc}") from exc
    if not isinstance(detail, dict):
        raise DataSourceError(f"未找到合约概况: {qmt_symbol}")
    return detail


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="使用 Big QMT get_instrument_detail 获取股票概况")
    parser.add_argument("--symbol", default=DEFAULT_SYMBOL, help="证券代码，默认 000001.SZ")
    parser.add_argument("--brief", action="store_true", help="只请求基础合约字段，即 is_detail=False")
    parser.add_argument("--timeout", type=float, default=30.0, help="RPC 超时秒数")
    parser.add_argument("--output", type=Path, help="可选 JSON 输出路径")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    symbol = normalize_symbol(args.symbol)
    try:
        detail = fetch_instrument_detail(symbol, is_detail=not args.brief, timeout=args.timeout)
        payload = {"stock_code": symbol, "is_detail": not args.brief, "detail": detail}
        text = json.dumps(payload, ensure_ascii=False, indent=2, default=str)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(text + "\n", encoding="utf-8")
            print(f"已保存：{args.output}")
        else:
            print(text)
        return 0
    except Exception as exc:
        print(f"获取股票概况失败：{exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
