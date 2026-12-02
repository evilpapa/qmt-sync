"""Synchronise Big QMT market data into selectable DuckDB and KDB-X targets.

Examples::

    uv run qmt-market-sync check
    uv run qmt-market-sync list-sectors
    uv run qmt-market-sync sync --targets duckdb --period 1d
    uv run qmt-market-sync sync --targets kdb --period 1m
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import socket
import sys
from contextlib import ExitStack, closing
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

from ..bridge import QmtBridgeClient
from ..kdb.store import KdbStore
from ..targets import MarketDataTarget, parse_targets
from ..tushare_client import TushareSyncClient
from .config import SyncConfig, load_sector_map
from .fetcher import fetch_batches
from .store import DuckDBStore
from .universe import discover_instruments

logger = logging.getLogger(__name__)


def parse_date(value: str) -> date:
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return date.fromisoformat(value) if fmt == "%Y-%m-%d" else date.fromisoformat(
                f"{value[:4]}-{value[4:6]}-{value[6:8]}"
            )
        except ValueError:
            continue
    raise argparse.ArgumentTypeError(f"日期格式应为 YYYYMMDD 或 YYYY-MM-DD: {value}")


def probe_port(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def command_check(config: SyncConfig) -> int:
    payload = {
        "duckdb_cli": shutil.which("duckdb") or "未找到",
        "duckdb_version": None,
        "duckdb_dir": str(config.duckdb_dir),
        "split_databases": {
            asset_type: str(config.database_path(asset_type))
            for asset_type in config.sector_map
            if config.database_path(asset_type).exists()
        },
        "kdb_x_port": f"{config.kdb_host}:{config.kdb_port}",
        "kdb_x_port_reachable": probe_port(config.kdb_host, config.kdb_port),
    }
    if payload["duckdb_cli"] != "未找到":
        import subprocess

        result = subprocess.run([payload["duckdb_cli"], "--version"], capture_output=True, text=True, check=False)
        payload["duckdb_version"] = result.stdout.strip() or result.stderr.strip()
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


def build_data_client(config: SyncConfig) -> QmtBridgeClient | TushareSyncClient:
    if config.data_source == "tushare":
        return TushareSyncClient(token=config.tushare_token, timeout=config.timeout)
    return QmtBridgeClient(timeout=config.timeout)


def command_list_sectors(config: SyncConfig) -> int:
    with closing(build_data_client(config)) as data_client:
        sectors = data_client.sector_list(allow_fallback=True)
    print("\n".join(sectors))
    return 0


def _error_asset_type(item: dict[str, str], symbol_types: dict[str, str]) -> str | None:
    return item.get("asset_type") or symbol_types.get(item.get("symbol", ""))


def _detail_date(value: object) -> pd.Timestamp | None:
    """Normalize QMT listing/delisting date fields."""
    if value is None or pd.isna(value):
        return None
    if isinstance(value, (date, pd.Timestamp)):
        parsed = pd.Timestamp(value)
    else:
        text = str(value).strip()
        if text.endswith(".0"):
            text = text[:-2]
        if len(text) != 8 or not text.isdigit() or text == "99999999":
            return None
        parsed = pd.to_datetime(text, format="%Y%m%d", errors="coerce")
    if pd.isna(parsed):
        return None
    return pd.Timestamp(parsed).normalize()


def fetch_instrument_details(
    qmt: QmtBridgeClient | TushareSyncClient,
    instruments: pd.DataFrame,
) -> tuple[pd.DataFrame, list[dict[str, str]]]:
    """Fetch and normalise contract details for each discovered security."""
    fetched_at = pd.Timestamp.utcnow().tz_localize(None)
    rows: list[dict[str, object]] = []
    errors: list[dict[str, str]] = []
    for item in instruments.to_dict(orient="records"):
        symbol = str(item["symbol"])
        try:
            detail = qmt.instrument_detail(symbol, is_detail=True)
            if not isinstance(detail, dict):
                raise ValueError("QMT 未返回标的详情")
        except Exception as exc:
            errors.append({
                "symbol": symbol,
                "asset_type": str(item["asset_type"]),
                "error_type": "instrument_detail",
                "error": str(exc),
            })
            continue
        rows.append({
            "symbol": symbol,
            "asset_type": str(item["asset_type"]),
            "market": str(item.get("market", "")),
            "instrument_name": str(detail.get("InstrumentName") or detail.get("name") or ""),
            "open_date": _detail_date(detail.get("OpenDate") or detail.get("open_date")),
            "expire_date": _detail_date(detail.get("ExpireDate") or detail.get("expire_date")),
            "detail_json": json.dumps(detail, ensure_ascii=False, default=str),
            "fetched_at": fetched_at,
        })
    return pd.DataFrame(rows, columns=[
        "symbol", "asset_type", "market", "instrument_name", "open_date",
        "expire_date", "detail_json", "fetched_at",
    ]), errors


def filter_instruments_by_open_date(
    instruments: pd.DataFrame,
    details: pd.DataFrame,
    end_date: date,
) -> tuple[pd.DataFrame, int]:
    """Skip instruments not yet listed by the end of the requested period."""
    if details.empty:
        return instruments.copy(), 0
    open_dates = details.set_index("symbol")["open_date"]
    end_timestamp = pd.Timestamp(end_date).normalize()
    keep: list[bool] = []
    for symbol in instruments["symbol"]:
        open_date = open_dates.get(symbol)
        keep.append(pd.isna(open_date) or pd.Timestamp(open_date) <= end_timestamp)
    filtered = instruments.loc[keep].reset_index(drop=True)
    return filtered, len(instruments) - len(filtered)


def _partition_bars_by_asset_type(
    bars: pd.DataFrame,
    asset_types: set[str],
) -> dict[str, pd.DataFrame]:
    if bars.empty or "asset_type" not in bars.columns:
        return {}
    return {
        asset_type: partition
        for asset_type in sorted(asset_types)
        if not (partition := bars[bars["asset_type"] == asset_type]).empty
    }


def _record_split_errors(
    stores: dict[str, DuckDBStore],
    run_ids: dict[str, str],
    items: list[dict[str, str]],
    symbol_types: dict[str, str],
) -> None:
    grouped: dict[str, list[dict[str, str]]] = {}
    for item in items:
        asset_type = _error_asset_type(item, symbol_types)
        if asset_type in stores:
            grouped.setdefault(asset_type, []).append(item)
    for asset_type, errors in grouped.items():
        stores[asset_type].record_errors(run_ids[asset_type], errors)


def command_sync(args: argparse.Namespace, config: SyncConfig) -> int:
    with ExitStack() as resources:
        summary = _sync_market_data(args, config, resources)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if summary["ok"] else 2


def _sync_market_data(
    args: argparse.Namespace,
    config: SyncConfig,
    resources: ExitStack,
) -> dict[str, object]:
    target_names = parse_targets(args.targets)
    period = args.period
    if period != "1d" and "duckdb" in target_names:
        raise ValueError("DuckDB 目标只支持 1d；分钟/tick 数据请使用 --targets kdb 或仅保留 kdb")
    asset_types = {item.strip() for item in args.asset_types.split(",") if item.strip()} if args.asset_types else None
    sector_map = load_sector_map(args.sector_config)
    data_client = resources.enter_context(closing(build_data_client(config)))
    instruments, universe_failures = discover_instruments(
        data_client,
        sector_map,
        asset_types=asset_types,
        limit=args.limit,
    )
    if universe_failures and not args.allow_partial:
        for failure in universe_failures:
            logger.warning(
                "标的发现失败 asset_type=%s sector=%s error=%s",
                failure.get("asset_type", ""),
                failure.get("sector", ""),
                failure.get("error", ""),
            )
        raise RuntimeError(
            "QMT 标的池发现不完整，请修正 universe.yaml 或使用 --allow-partial：\n"
            + json.dumps(universe_failures, ensure_ascii=False)
        )
    for failure in universe_failures:
        logger.warning(
            "标的发现失败 asset_type=%s sector=%s error=%s",
            failure.get("asset_type", ""),
            failure.get("sector", ""),
            failure.get("error", ""),
        )
    if instruments.empty:
        raise RuntimeError("没有发现任何可同步标的")

    end_date = args.end or date.today()
    start_date = args.start or parse_date(config.qmt_start_date)
    instrument_details, detail_failures = fetch_instrument_details(data_client, instruments)
    if detail_failures and not args.allow_partial:
        raise RuntimeError(
            "QMT 合约详情获取不完整，请使用 --allow-partial：\n"
            + json.dumps(detail_failures, ensure_ascii=False)
        )
    for failure in detail_failures:
        logger.warning(
            "合约详情获取失败 symbol=%s error=%s",
            failure.get("symbol", ""),
            failure.get("error", ""),
        )
    bar_instruments, skipped_before_listing = filter_instruments_by_open_date(
        instruments,
        instrument_details,
        end_date,
    )
    if skipped_before_listing:
        logger.info("跳过同步未上市标的 count=%d end_date=%s", skipped_before_listing, end_date)
    symbol_types = dict(zip(instruments["symbol"], instruments["asset_type"]))
    active_asset_types = sorted(set(symbol_types.values()))
    expected_source = config.expected_source_name
    duckdb_stores: dict[str, DuckDBStore] = {}
    kdb_target: MarketDataTarget | None = None
    if "duckdb" in target_names:
        for asset_type in active_asset_types:
            store = DuckDBStore(config.database_path(asset_type))
            resources.callback(store.close)
            store.initialize()
            store.ensure_source_compatible({expected_source})
            duckdb_stores[asset_type] = store
    if "kdb" in target_names:
        kdb_target = KdbStore(
            config.kdb_host,
            config.kdb_port,
            username=config.kdb_username,
            password=config.kdb_password,
            timeout=config.timeout,
        )
        resources.callback(kdb_target.close)
        kdb_target.initialize()
        if hasattr(kdb_target, "ensure_source_compatible"):
            kdb_target.ensure_source_compatible({expected_source}, period=period)

    errors: list[dict[str, str]] = [
        {
            "symbol": "",
            "asset_type": item.get("asset_type", ""),
            "error_type": "universe",
            "error": json.dumps(item, ensure_ascii=False),
        }
        for item in universe_failures
    ] + detail_failures
    bars_by_target: dict[str, object] = {}
    if duckdb_stores:
        bars_by_target["duckdb"] = {asset_type: 0 for asset_type in active_asset_types}
    if kdb_target is not None:
        bars_by_target["kdb"] = 0
    run_ids: dict[str, str] = {}
    duckdb_asset_types = set(duckdb_stores)
    try:
        for asset_type, store in duckdb_stores.items():
            partition = instruments[instruments["asset_type"] == asset_type]
            store.upsert_instruments(partition)
            detail_partition = instrument_details[instrument_details["asset_type"] == asset_type]
            store.upsert_instrument_details(detail_partition)
            logger.info("标的元数据导入成功 target=duckdb/%s count=%d", asset_type, len(partition))
        if kdb_target is not None:
            kdb_target.upsert_instruments(instruments)
            logger.info("标的元数据导入成功 target=kdb count=%d", len(instruments))

        if args.incremental:
            latest_values = []
            for store in duckdb_stores.values():
                latest = store.latest_bar_time(period)
                if latest is not None:
                    latest_values.append(pd.Timestamp(latest).date())
            if kdb_target is not None:
                latest = kdb_target.latest_bar_time(period)
                if latest is not None:
                    latest_values.append(pd.Timestamp(latest).date())
            if latest_values:
                start_date = max(start_date, min(latest_values) - timedelta(days=config.overlap_days))
        for asset_type, store in duckdb_stores.items():
            run_ids[asset_type] = store.start_run(
                start_date,
                end_date,
                args.dividend_type or config.dividend_type,
            )
        _record_split_errors(duckdb_stores, run_ids, errors, symbol_types)

        if not args.dry_run and not bar_instruments.empty:
            for batch_result in fetch_batches(
                data_client,
                bar_instruments,
                start_date,
                end_date,
                batch_size=max(1, args.batch_size or config.batch_size),
                period=period,
                dividend_type=args.dividend_type or config.dividend_type,
                download_missing=args.download_missing,
            ):
                batch_errors = [
                    {**item, "asset_type": symbol_types.get(item.get("symbol", ""), "")}
                    for item in batch_result.errors
                ]
                for item in batch_errors:
                    logger.warning(
                        "行情同步失败 symbol=%s type=%s error=%s",
                        item.get("symbol", ""),
                        item.get("error_type", "unknown"),
                        item.get("error", ""),
                    )
                errors.extend(batch_errors)
                _record_split_errors(duckdb_stores, run_ids, batch_errors, symbol_types)

                if batch_result.bars.empty:
                    continue

                if kdb_target is not None:
                    try:
                        written = kdb_target.write_bars(batch_result.bars, period=period)
                    except Exception as exc:
                        write_errors = []
                        symbol_counts = batch_result.bars.groupby("symbol", sort=False).size().to_dict()
                        for symbol, count in symbol_counts.items():
                            logger.warning(
                                "行情导入失败 target=kdb symbol=%s period=%s bars=%d error=%s",
                                symbol, period, count, exc,
                            )
                            write_errors.append({
                                "symbol": symbol,
                                "asset_type": symbol_types.get(symbol, ""),
                                "error_type": "target_write",
                                "error": f"kdb: {exc}",
                            })
                        errors.extend(write_errors)
                        _record_split_errors(duckdb_stores, run_ids, write_errors, symbol_types)
                    else:
                        bars_by_target["kdb"] += written  # type: ignore[operator]
                        logger.info("行情导入成功 target=kdb period=%s bars=%d", period, written)

                for asset_type, bars in _partition_bars_by_asset_type(
                    batch_result.bars, duckdb_asset_types,
                ).items():
                    store = duckdb_stores[asset_type]
                    symbol_counts = bars.groupby("symbol", sort=False).size().to_dict()
                    try:
                        written = store.write_bars(bars, period=period)
                    except Exception as exc:
                        write_errors = [
                            {
                                "symbol": symbol,
                                "asset_type": asset_type,
                                "error_type": "target_write",
                                "error": f"duckdb/{asset_type}: {exc}",
                            }
                            for symbol in symbol_counts
                        ]
                        errors.extend(write_errors)
                        _record_split_errors(duckdb_stores, run_ids, write_errors, symbol_types)
                        continue
                    duckdb_counts = bars_by_target["duckdb"]
                    assert isinstance(duckdb_counts, dict)
                    duckdb_counts[asset_type] += written
                    expected = sum(symbol_counts.values())
                    if written != expected:
                        logger.warning(
                            "行情导入数量异常 target=duckdb/%s period=%s expected=%d written=%d",
                            asset_type, period, expected, written,
                        )
                    else:
                        logger.info(
                            "行情导入成功 target=duckdb/%s period=%s bars=%d",
                            asset_type, period, written,
                        )
        status = "success" if not errors else "partial"
        for asset_type, store in duckdb_stores.items():
            type_errors = [
                item for item in errors
                if _error_asset_type(item, symbol_types) == asset_type
            ]
            duckdb_counts = bars_by_target["duckdb"]
            assert isinstance(duckdb_counts, dict)
            store.finish_run(
                run_ids[asset_type],
                status=status,
                instrument_count=int((instruments["asset_type"] == asset_type).sum()),
                bar_count=duckdb_counts[asset_type],
                error_count=len(type_errors),
                message="存在未返回数据或板块失败" if type_errors else "",
            )
    except Exception as exc:
        for asset_type, store in duckdb_stores.items():
            run_id = run_ids.get(asset_type)
            if run_id:
                duckdb_counts = bars_by_target["duckdb"]
                assert isinstance(duckdb_counts, dict)
                store.finish_run(
                    run_id,
                    status="failed",
                    instrument_count=int((instruments["asset_type"] == asset_type).sum()),
                    bar_count=duckdb_counts[asset_type],
                    error_count=len(errors) + 1,
                    message=str(exc),
                )
        raise
    return {
        "ok": not errors,
        "data_source": config.data_source,
        "source": expected_source,
        "targets": target_names,
        "period": period,
        "run_id": run_ids or None,
        "instrument_count": len(instruments),
        "instrument_detail_count": len(instrument_details),
        "instrument_detail_error_count": len(detail_failures),
        "skipped_before_listing": skipped_before_listing,
        "bars_by_target": bars_by_target,
        "error_count": len(errors),
        "database_dir": str(config.duckdb_dir),
        "databases": {
            asset_type: str(config.database_path(asset_type))
            for asset_type in active_asset_types
        },
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="将 Big QMT 或 Tushare 行情同步到可选的 DuckDB/KDB-X 目标")
    parser.add_argument(
        "--data-source",
        choices=["qmt", "tushare"],
        help="同步数据源：qmt（默认，写 source=xtquant）或 tushare（写 source=tushare）",
    )
    parser.add_argument(
        "--duckdb-dir",
        help="拆分后的 DuckDB 目录（qmt 默认 QMT_DUCKDB_DIR 或 data/qmt；tushare 默认 TUSHARE_DUCKDB_DIR/DUCKDB_DIR 或 data/tushare）",
    )
    parser.add_argument(
        "--tushare-token", "--account-id",
        dest="tushare_token",
        help="Tushare Pro Token（仅 --data-source tushare 生效，默认读 TUSHARE_TOKEN；保留 --account-id 兼容旧参数）",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("check", help="检查 DuckDB 文件、CLI 和 KDB-X 预留端口")
    subparsers.add_parser("list-sectors", help="读取所选数据源的可用板块列表")

    sync = subparsers.add_parser("sync", help="同步行情数据")
    sync.add_argument("--targets", default="duckdb", help="同步目标，逗号分隔：duckdb、kdb；默认 duckdb")
    sync.add_argument(
        "--period", choices=["1d", "1w", "1mon", "1m", "5m", "15m", "30m", "60m", "tick"],
        default="1d", help="行情数据周期",
    )
    sync.add_argument("--start", type=parse_date, help="开始日期，默认 20000101")
    sync.add_argument("--end", type=parse_date, help="结束日期，默认今天")
    sync.add_argument("--incremental", action="store_true", help="从数据库最新日期附近增量同步")
    sync.add_argument("--asset-types", help="逗号分隔：stock,index,fund,bond,repo,warrant,etf")
    sync.add_argument("--sector-config", default=str(Path(__file__).with_name("universe.yaml")))
    sync.add_argument("--batch-size", type=int, help="每批请求代码数量")
    sync.add_argument("--limit", type=int, help="仅同步前 N 个标的，用于冒烟测试")
    sync.add_argument("--dividend-type", choices=["none", "front", "back"], help="复权方式，默认 none 不复权")
    sync.add_argument("--download-missing", action="store_true", help="本地缓存缺失时触发 QMT 历史补下载")
    sync.add_argument("--allow-partial", action="store_true", help="允许部分板块或标的失败")
    sync.add_argument("--dry-run", action="store_true", help="只发现标的并写入 instrument_master，不拉行情")
    return parser


def report_error(exc: Exception) -> None:
    print(f"同步命令失败: {exc}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = SyncConfig.from_env(
            data_source=args.data_source,
            duckdb_dir=args.duckdb_dir,
            tushare_token=args.tushare_token,
        )
        if args.command == "check":
            return command_check(config)
        if args.command == "list-sectors":
            return command_list_sectors(config)
        return command_sync(args, config)
    except Exception as exc:
        report_error(exc)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
