"""Offline tests for the QMT-to-DuckDB/KDB-X synchronisation layer."""

import json
import sys
import types
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, Mock, patch

import pandas as pd
import pytest

from qmt_sync.bridge import QmtBridgeClient
from qmt_sync.duckdb import sync
from qmt_sync.duckdb.config import SyncConfig, load_sector_map
from qmt_sync.duckdb.fetcher import BatchResult, fetch_batches
from qmt_sync.duckdb.store import DuckDBStore
from qmt_sync.duckdb.sync import (
    _partition_bars_by_asset_type,
    fetch_instrument_details,
    filter_instruments_by_open_date,
)
from qmt_sync.duckdb.universe import discover_instruments
from qmt_sync.kdb.store import KdbStore
from qmt_sync.targets import parse_targets
from qmt_sync.tushare_client import TushareSyncClient


class DuckDbSyncTest(unittest.TestCase):
    def test_sector_config_does_not_restore_commented_default_groups(self):
        with TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "universe.yaml"
            path.write_text(
                "asset_groups:\n  stock:\n    - 沪深A股\n  etf:\n    - 沪深ETF\n",
                encoding="utf-8",
            )
            self.assertEqual(
                load_sector_map(path),
                {"stock": ["沪深A股"], "etf": ["沪深ETF"]},
            )

    def test_instrument_details_are_upserted_with_normalized_dates(self):
        with TemporaryDirectory() as temp_dir:
            store = DuckDBStore(Path(temp_dir) / "stock.duckdb")
            try:
                store.initialize()
                details = pd.DataFrame([{
                    "symbol": "600000.SH", "asset_type": "stock", "market": "SH",
                    "instrument_name": "浦发银行", "open_date": "19991110",
                    "expire_date": None, "detail_json": '{"OpenDate": 19991110}',
                    "fetched_at": pd.Timestamp("2026-09-22"),
                }])
                store.upsert_instrument_details(details)
                row = store.connection.execute(
                    "SELECT symbol, open_date, detail_json FROM instrument_details"
                ).fetchone()
                self.assertEqual(row, ("600000.SH", pd.Timestamp("1999-11-10").date(), details.iloc[0]["detail_json"]))
            finally:
                store.close()

    def test_open_date_filter_skips_future_instruments(self):
        instruments = pd.DataFrame([
            {"symbol": "600000.SH", "asset_type": "stock"},
            {"symbol": "600001.SH", "asset_type": "stock"},
            {"symbol": "600002.SH", "asset_type": "stock"},
        ])
        details = pd.DataFrame([
            {"symbol": "600000.SH", "open_date": pd.Timestamp("1999-11-10")},
            {"symbol": "600001.SH", "open_date": pd.Timestamp("2027-01-01")},
        ])
        filtered, skipped = filter_instruments_by_open_date(
            instruments,
            details,
            end_date=pd.Timestamp("2026-09-22").date(),
        )
        self.assertEqual(filtered["symbol"].tolist(), ["600000.SH", "600002.SH"])
        self.assertEqual(skipped, 1)

    def test_fetch_instrument_details_normalizes_open_date(self):
        class FakeQmt:
            def instrument_detail(self, symbol, **_kwargs):
                return {
                    "InstrumentName": f"name-{symbol}",
                    "OpenDate": 20270101 if symbol == "600001.SH" else 19991110,
                    "ExpireDate": 99999999,
                }

        details, errors = fetch_instrument_details(
            FakeQmt(),
            pd.DataFrame([
                {"symbol": "600000.SH", "asset_type": "stock", "market": "SH"},
                {"symbol": "600001.SH", "asset_type": "stock", "market": "SH"},
            ]),
        )
        self.assertEqual(errors, [])
        self.assertEqual(details["open_date"].dt.strftime("%Y%m%d").tolist(), ["19991110", "20270101"])
        self.assertTrue(details["expire_date"].isna().all())

    def test_duckdb_upserts_are_idempotent(self):
        with TemporaryDirectory() as temp_dir:
            store = DuckDBStore(Path(temp_dir) / "market.duckdb")
            try:
                store.initialize()
                instruments = pd.DataFrame([{
                    "symbol": "600000.SH", "market": "SH", "asset_type": "stock",
                    "source_sectors": "沪深A股",
                }])
                bars = pd.DataFrame([{
                    "symbol": "600000.SH", "market": "SH", "asset_type": "stock",
                    "trade_date": pd.Timestamp("2024-01-02"), "open": 10.0, "high": 11.0,
                    "low": 9.0, "close": 10.5, "volume": 100.0, "amount": 1050.0,
                    "dividend_type": "none", "source": "test",
                    "ingested_at": pd.Timestamp("2024-01-03"),
                }])
                store.upsert_instruments(instruments)
                store.upsert_bars(bars)
                store.upsert_bars(bars.assign(close=12.0))
                self.assertEqual(store.connection.execute("SELECT count(*) FROM daily_bars").fetchone()[0], 1)
                self.assertEqual(store.connection.execute("SELECT close FROM daily_bars").fetchone()[0], 12.0)
            finally:
                store.close()

    def test_universe_deduplicates_and_prefers_etf_classification(self):
        class FakeXtdata:
            def get_stock_list_in_sector(self, sector_name):
                return {
                    "沪深A股": ["600000.SH", "510300.SH"],
                    "沪深基金": ["510300.SH", "159919.SZ"],
                }[sector_name]

        client = QmtBridgeClient(xtdata_client=FakeXtdata())
        self.addCleanup(client.close)
        frame, failures = discover_instruments(client, {"stock": ["沪深A股"], "etf": ["沪深基金"]})

        self.assertEqual(failures, [])
        self.assertEqual(frame.set_index("symbol").loc["510300.SH", "asset_type"], "etf")
        self.assertEqual(frame["symbol"].tolist(), ["510300.SH", "159919.SZ", "600000.SH"])

    def test_qmt_daily_bars_keeps_batch_when_amount_is_missing(self):
        calls = []

        class FakeXtdata:
            def get_market_data_ex(self, **params):
                calls.append(("get_market_data_ex", params))
                return {
                    "600000.SH": [{"time": "20240102", "open": 10, "high": 11, "low": 9, "close": 10.5, "volume": 100}],
                    "000001.SZ": [{"time": "20240102", "open": 8, "high": 9, "low": 7, "close": 8.5, "volume": 200, "amount": 1700}],
                }

        client = QmtBridgeClient(xtdata_client=FakeXtdata())
        result = client.daily_bars(["600000.SH", "000001.SZ"], "20240101", "20240103")

        self.assertEqual(set(result), {"600000.SH", "000001.SZ"})
        self.assertTrue(pd.isna(result["600000.SH"]["amount"].iloc[0]))
        self.assertEqual(result["000001.SZ"]["amount"].iloc[0], 1700)
        self.assertEqual(calls[0][0], "get_market_data_ex")

    def test_qmt_download_missing_uses_supported_download_params(self):
        calls = []

        class FakeXtdata:
            @staticmethod
            def get_market_data_ex(**params):
                calls.append(("get_market_data_ex", params))
                if len([item for item in calls if item[0] == "get_market_data_ex"]) == 1:
                    return {"000001.SZ": []}
                return {
                    "000001.SZ": [{
                        "time": "20240102", "open": 8, "high": 9, "low": 7,
                        "close": 8.5, "volume": 200, "amount": 1700,
                    }],
                }

            def download_history_data2(self, **params):
                calls.append(("download_history_data2", params))
                return None

        client = QmtBridgeClient(xtdata_client=FakeXtdata())
        result = client.daily_bars(
            ["000001.SZ"], "20240101", "20240103", download_missing=True,
        )

        self.assertEqual(len(result["000001.SZ"]), 1)
        self.assertEqual(calls[1][0], "download_history_data2")
        self.assertNotIn("dividend_type", calls[1][1])
        self.assertEqual(calls[1][1]["end_time"], "20240103")
        self.assertEqual(calls[2][0], "get_market_data_ex")

    def test_sector_list_explicitly_allows_qmt_fallback(self):
        calls = []

        class FakeXtdata:
            def get_sector_list(self, **params):
                calls.append(("get_sector_list", params))
                return ["沪深A股", "沪深ETF"]

        client = QmtBridgeClient(xtdata_client=FakeXtdata())
        self.assertEqual(client.sector_list(allow_fallback=True), ["沪深A股", "沪深ETF"])
        self.assertEqual(calls[0][1], {"allow_fallback": True})

    def test_market_bars_normalizes_tick_fields_for_kdb(self):
        class FakeXtdata:
            def get_market_data_ex(self, **params):
                if params["period"] != "tick":
                    raise AssertionError("expected tick period")
                return {
                    "600000.SH": [{
                        "time": 1704168600000,
                        "lastPrice": 10.1,
                        "volume": 100,
                        "amount": 1010,
                        "bidPrice": 10.0,
                        "askPrice": 10.2,
                        "bidVol": 50,
                        "askVol": 60,
                    }],
                }

        client = QmtBridgeClient(xtdata_client=FakeXtdata())
        frame = client.market_bars(["600000.SH"], "20240102", "20240102", period="tick")["600000.SH"]

        self.assertEqual(frame["last"].iloc[0], 10.1)
        self.assertEqual(frame["bid"].iloc[0], 10.0)
        self.assertEqual(frame["ask_volume"].iloc[0], 60)
        self.assertTrue(pd.isna(frame["close"].iloc[0]))

    def test_parse_targets_deduplicates_and_rejects_unknown_targets(self):
        self.assertEqual(parse_targets("duckdb,kdb,duckdb"), ["duckdb", "kdb"])
        with self.assertRaises(ValueError):
            parse_targets("duckdb,parquet")

    def test_fetch_batches_records_empty_symbol_without_losing_other_symbols(self):
        class FakeQmt:
            def market_bars(self, symbols, start_date, end_date, **kwargs):
                return {
                    symbols[0]: pd.DataFrame([{
                        "bar_time": pd.Timestamp("2024-01-02"), "open": 1, "high": 2,
                        "low": 0.5, "close": 1.5, "last": float("nan"), "volume": 10, "amount": 15,
                        "bid": float("nan"), "ask": float("nan"), "bid_volume": float("nan"), "ask_volume": float("nan"),
                    }]),
                    symbols[1]: pd.DataFrame(),
                }

        instruments = pd.DataFrame([
            {"symbol": "600000.SH", "market": "SH", "asset_type": "stock", "source_sectors": "沪深A股"},
            {"symbol": "159919.SZ", "market": "SZ", "asset_type": "etf", "source_sectors": "沪深ETF"},
        ])
        result = next(fetch_batches(FakeQmt(), instruments, "20240101", "20240103", batch_size=10, dividend_type="none"))

        self.assertEqual(len(result.bars), 1)
        self.assertEqual(result.bars.iloc[0]["symbol"], "600000.SH")
        self.assertEqual(result.bars.iloc[0]["source"], "unknown")
        self.assertEqual(result.errors[0]["symbol"], "159919.SZ")

    def test_empty_bar_batch_is_safe_to_partition(self):
        self.assertEqual(_partition_bars_by_asset_type(pd.DataFrame(), {"stock", "etf"}), {})


@pytest.fixture
def sync_data_client(monkeypatch):
    client = Mock(spec=QmtBridgeClient)
    client.stock_list_in_sector.return_value = ["600000.SH"]
    client.instrument_detail.return_value = {"OpenDate": "19991110"}
    monkeypatch.setattr(sync, "QmtBridgeClient", Mock(return_value=client))
    return client


@pytest.mark.parametrize(("targets", "period"), [("kdb", "1m"), ("kdb", "tick"), ("duckdb,kdb", "1d")])
def test_cli_writes_bars_to_selected_targets(
    targets, period, sync_data_client, monkeypatch, tmp_path, capsys,
):
    bars = pd.DataFrame([{"symbol": "600000.SH", "asset_type": "stock"}])
    fetch = Mock(return_value=iter([BatchResult(bars, [])]))
    monkeypatch.setattr(sync, "fetch_batches", fetch)
    kdb = Mock()
    kdb.write_bars.return_value = 1
    monkeypatch.setattr(sync, "KdbStore", Mock(return_value=kdb))
    duckdb = Mock()
    duckdb.write_bars.return_value = 1
    duckdb.start_run.return_value = "test-run"
    duckdb_constructor = Mock(return_value=duckdb)
    monkeypatch.setattr(sync, "DuckDBStore", duckdb_constructor)

    result = sync.main([
        "--duckdb-dir", str(tmp_path), "sync", "--targets", targets,
        "--period", period, "--asset-types", "stock",
    ])

    assert result == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["period"] == period
    assert summary["bars_by_target"]["kdb"] == 1
    assert fetch.call_args.kwargs["period"] == period
    assert kdb.write_bars.call_args.args[0] is bars
    assert kdb.write_bars.call_args.kwargs == {"period": period}
    kdb.close.assert_called_once_with()
    sync_data_client.close.assert_called_once_with()
    if "duckdb" in targets:
        assert summary["bars_by_target"]["duckdb"] == {"stock": 1}
        duckdb.close.assert_called_once_with()
    else:
        duckdb_constructor.assert_not_called()
        assert "duckdb" not in summary["bars_by_target"]


def test_cli_closes_every_open_store_on_schema_failure(sync_data_client, monkeypatch, capsys):
    first, failing = Mock(), Mock()
    sync_data_client.stock_list_in_sector.side_effect = [["600000.SH"], ["430047.BJ"], ["510300.SH"]]
    failing.initialize.side_effect = RuntimeError("schema failed")
    monkeypatch.setattr(sync, "DuckDBStore", Mock(side_effect=[first, failing]))

    assert sync.main(["sync", "--asset-types", "stock,etf"]) == 2
    assert "schema failed" in capsys.readouterr().err
    failing.close.assert_called_once_with()
    first.close.assert_called_once_with()
    sync_data_client.close.assert_called_once_with()


def test_cli_closes_client_on_discovery_failure(sync_data_client, capsys):
    sync_data_client.stock_list_in_sector.side_effect = RuntimeError("discovery failed")

    assert sync.main(["sync", "--asset-types", "stock"]) == 2
    assert "discovery failed" in capsys.readouterr().err
    sync_data_client.close.assert_called_once_with()


def test_cli_universe_discovery_uses_the_same_client_even_when_falsy(monkeypatch, capsys):
    client = MagicMock()
    client.__bool__.return_value = False
    client.stock_list_in_sector.side_effect = RuntimeError("borrowed client query failed")
    factory = Mock(return_value=client)
    monkeypatch.setattr(sync, "QmtBridgeClient", factory)
    with patch.object(QmtBridgeClient, "__init__", side_effect=AssertionError("opened a second client")) as unexpected:
        assert sync.main(["sync", "--asset-types", "stock"]) == 2

    assert "borrowed client query failed" in capsys.readouterr().err
    factory.assert_called_once()
    unexpected.assert_not_called()
    assert client.stock_list_in_sector.called
    client.close.assert_called_once_with()


def test_cli_reports_invalid_environment_before_opening_client(monkeypatch, capsys):
    monkeypatch.setenv("KDB_PORT", "invalid-port")
    client = Mock()
    monkeypatch.setattr(sync, "QmtBridgeClient", client)

    assert sync.main(["list-sectors"]) == 2
    error = capsys.readouterr().err
    assert "同步命令失败" in error
    assert "invalid-port" in error
    assert "Traceback" not in error
    client.assert_not_called()


@pytest.mark.parametrize("session_tz", ["Asia/Shanghai", "UTC"])
def test_duckdb_daily_bars_shanghai_and_utc_idempotent_with_same_batch_duplicates(session_tz, tmp_path):
    class FakeXtdata:
        def __init__(self, closes):
            self.closes = closes

        def get_market_data_ex(self, **_params):
            return {
                "600000.SH": [
                    {
                        "time": "20261124", "open": 10.0, "high": 11.0,
                        "low": 9.8, "close": close_val, "volume": 100, "amount": 1050,
                    }
                    for close_val in self.closes
                ],
            }

    instruments = pd.DataFrame([{
        "symbol": "600000.SH", "market": "SH", "asset_type": "stock", "source_sectors": "沪深A股",
    }])
    db_path = tmp_path / f"stock_{session_tz.replace('/', '_')}.duckdb"

    store = DuckDBStore(db_path)
    try:
        store.connection.execute(f"SET TimeZone = '{session_tz}'")
        store.initialize()
        first_client = QmtBridgeClient(xtdata_client=FakeXtdata([10.5, 10.8]))
        first_batch = next(fetch_batches(
            first_client, instruments, "20261124", "20261124", batch_size=10, dividend_type="none",
        ))
        assert first_batch.errors == []
        assert store.write_bars(first_batch.bars, period="1d") == 1
        assert store.connection.execute(
            "SELECT trade_date, close, source FROM daily_bars"
        ).fetchall() == [(date(2026, 11, 24), 10.8, "xtquant")]

        rerun_client = QmtBridgeClient(xtdata_client=FakeXtdata([11.2]))
        rerun_batch = next(fetch_batches(
            rerun_client, instruments, "20261124", "20261124", batch_size=10, dividend_type="none",
        ))
        assert store.write_bars(rerun_batch.bars, period="1d") == 1
        assert store.connection.execute(
            "SELECT trade_date, close, source FROM daily_bars"
        ).fetchall() == [(date(2026, 11, 24), 11.2, "xtquant")]
    finally:
        store.close()

    other_tz = "UTC" if session_tz == "Asia/Shanghai" else "Asia/Shanghai"
    reopened = DuckDBStore(db_path)
    try:
        reopened.connection.execute(f"SET TimeZone = '{other_tz}'")
        cross_tz_client = QmtBridgeClient(xtdata_client=FakeXtdata([11.5]))
        cross_tz_batch = next(fetch_batches(
            cross_tz_client, instruments, "20261124", "20261124", batch_size=10, dividend_type="none",
        ))
        assert reopened.write_bars(cross_tz_batch.bars, period="1d") == 1
        assert reopened.connection.execute(
            "SELECT trade_date, close, source FROM daily_bars"
        ).fetchall() == [(date(2026, 11, 24), 11.5, "xtquant")]
    finally:
        reopened.close()


def test_duckdb_write_bars_handles_tz_aware_and_legacy_db_continuation(tmp_path):
    db_path = tmp_path / "legacy_stock.duckdb"
    # Seed legacy DB under Asia/Shanghai with native DATE row.
    legacy = DuckDBStore(db_path)
    try:
        legacy.connection.execute("SET TimeZone = 'Asia/Shanghai'")
        legacy.initialize()
        legacy.connection.execute(
            """
            INSERT INTO daily_bars VALUES (
                '600000.SH', 'SH', 'stock', DATE '2026-11-24',
                10.0, 10.5, 9.9, 10.2, 100.0, 1020.0,
                'none', 'xtquant', TIMESTAMP '2026-11-24 16:05:00'
            )
            """
        )
    finally:
        legacy.close()

    # Reopen under UTC and write tz-aware Shanghai & UTC timestamps for the same Shanghai trading day.
    store = DuckDBStore(db_path)
    try:
        store.connection.execute("SET TimeZone = 'UTC'")
        tz_bars = pd.DataFrame([
            {
                "symbol": "600000.SH", "market": "SH", "asset_type": "stock",
                "bar_time": pd.Timestamp("2026-11-24 00:00:00+08:00"),
                "open": 10.0, "high": 11.0, "low": 9.8, "close": 10.6,
                "volume": 100.0, "amount": 1060.0, "dividend_type": "none",
                "source": "xtquant", "ingested_at": pd.Timestamp("2026-11-24 08:10:00"),
            },
            {
                "symbol": "600000.SH", "market": "SH", "asset_type": "stock",
                "bar_time": pd.Timestamp("2026-11-23 16:00:00+00:00"),
                "open": 10.0, "high": 11.0, "low": 9.8, "close": 10.9,
                "volume": 110.0, "amount": 1199.0, "dividend_type": "none",
                "source": "xtquant", "ingested_at": pd.Timestamp("2026-11-24 08:11:00"),
            },
        ])
        assert store.write_bars(tz_bars, period="1d") == 1
        assert store.connection.execute(
            "SELECT trade_date, close, source FROM daily_bars"
        ).fetchall() == [(date(2026, 11, 24), 10.9, "xtquant")]
    finally:
        store.close()


def test_sync_config_uses_isolated_qmt_defaults_and_ignores_tushare_env(monkeypatch):
    for key in (
        "QMT_DUCKDB_DIR", "QMT_TIMEOUT_SECONDS", "QMT_SYNC_BATCH_SIZE",
        "QMT_SYNC_START_DATE", "QMT_SYNC_OVERLAP_DAYS", "QMT_SYNC_DIVIDEND_TYPE",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("DUCKDB_DIR", "/legacy/tushare-data")
    monkeypatch.setenv("TUSHARE_TIMEOUT_SECONDS", "99")
    monkeypatch.setenv("TUSHARE_SYNC_BATCH_SIZE", "999")
    monkeypatch.setenv("TUSHARE_SYNC_START_DATE", "20100101")

    default_cfg = SyncConfig.from_env()
    assert default_cfg.duckdb_dir == Path("data/qmt")
    assert default_cfg.timeout == 30.0
    assert default_cfg.batch_size == 100
    assert default_cfg.qmt_start_date == "20000101"

    monkeypatch.setenv("QMT_DUCKDB_DIR", "/tmp/isolated-qmt")
    monkeypatch.setenv("QMT_TIMEOUT_SECONDS", "12.5")
    monkeypatch.setenv("QMT_SYNC_BATCH_SIZE", "50")
    custom_cfg = SyncConfig.from_env()
    assert custom_cfg.duckdb_dir == Path("/tmp/isolated-qmt")
    assert custom_cfg.timeout == 12.5
    assert custom_cfg.batch_size == 50


def test_duckdb_store_refuses_overwriting_existing_tushare_rows_and_mixed_source(tmp_path):
    db_path = tmp_path / "stock.duckdb"
    store = DuckDBStore(db_path)
    try:
        store.initialize()
        store.connection.execute(
            """
            INSERT INTO daily_bars VALUES (
                '600000.SH', 'SH', 'stock', DATE '2026-11-24',
                10.0, 10.5, 9.9, 10.2, 100.0, 1020.0,
                'none', 'tushare', TIMESTAMP '2026-11-24 16:05:00'
            )
            """
        )
        same_key_qmt = pd.DataFrame([{
            "symbol": "600000.SH", "market": "SH", "asset_type": "stock",
            "bar_time": pd.Timestamp("2026-11-24"), "open": 10.0, "high": 12.0,
            "low": 9.5, "close": 11.8, "volume": 200.0, "amount": 2360.0,
            "dividend_type": "none", "source": "xtquant",
            "ingested_at": pd.Timestamp("2026-11-24 16:10:00"),
        }])
        with pytest.raises(ValueError, match="tushare"):
            store.write_bars(same_key_qmt, period="1d")

        other_day_qmt = same_key_qmt.assign(bar_time=pd.Timestamp("2026-11-25"))
        with pytest.raises(ValueError, match="tushare"):
            store.write_bars(other_day_qmt, period="1d")

        assert store.connection.execute(
            "SELECT trade_date, close, source FROM daily_bars"
        ).fetchall() == [(date(2026, 11, 24), 10.2, "tushare")]
    finally:
        store.close()


def test_cli_refuses_legacy_tushare_duckdb_without_mutating_tables(
    sync_data_client, tmp_path, capsys,
):
    db_path = tmp_path / "stock.duckdb"
    seed = DuckDBStore(db_path)
    try:
        seed.initialize()
        seed.connection.execute(
            """
            INSERT INTO daily_bars VALUES (
                '600000.SH', 'SH', 'stock', DATE '2026-11-24',
                10.0, 10.5, 9.9, 10.2, 100.0, 1020.0,
                'none', 'tushare', TIMESTAMP '2026-11-24 16:05:00'
            )
            """
        )
    finally:
        seed.close()

    code = sync.main([
        "--duckdb-dir", str(tmp_path), "sync", "--targets", "duckdb", "--asset-types", "stock",
    ])
    assert code == 2
    assert "tushare" in capsys.readouterr().err

    check = DuckDBStore(db_path)
    try:
        assert check.connection.execute(
            "SELECT trade_date, close, source FROM daily_bars"
        ).fetchall() == [(date(2026, 11, 24), 10.2, "tushare")]
        assert check.connection.execute("SELECT count(*) FROM instrument_master").fetchone()[0] == 0
        assert check.connection.execute("SELECT count(*) FROM sync_runs").fetchone()[0] == 0
    finally:
        check.close()


def test_kdb_store_refuses_foreign_tushare_rows_and_normalizes_shanghai_tz(monkeypatch):
    class FakeQConnection:
        def __init__(self, **_kwargs):
            self.rows = []
            self.upserts = []

        def __call__(self, query, *args):
            if "exec distinct source from market_bars where period = x" in query:
                period = args[0]
                return [row["source"] for row in self.rows if row["period"] == period]
            if "exec distinct source from market_bars" in query:
                return [row["source"] for row in self.rows]
            if "market_bars upsert x" in query:
                frame = args[0]
                self.upserts.append(frame.copy())
                self.rows.extend(frame.to_dict(orient="records"))
                return False
            return False

        def close(self):
            return None

    created = []

    def make_conn(**kwargs):
        conn = FakeQConnection(**kwargs)
        created.append(conn)
        return conn

    fake_kx = types.SimpleNamespace(QConnection=make_conn, toq=lambda df: df.copy())
    monkeypatch.setitem(sys.modules, "pykx", fake_kx)

    store = KdbStore()
    conn = created[0]
    conn.rows.append({
        "symbol": "600000.SH", "period": "1d",
        "bar_time": pd.Timestamp("2026-11-24"), "close": 10.2, "source": "tushare",
    })
    incoming = pd.DataFrame([
        {
            "symbol": "600000.SH", "market": "SH", "asset_type": "stock",
            "bar_time": pd.Timestamp("2026-11-23 16:00:00+00:00"),
            "open": 10.0, "high": 11.0, "low": 9.8, "close": 10.6,
            "volume": 100.0, "amount": 1060.0, "dividend_type": "none",
            "source": "xtquant", "ingested_at": pd.Timestamp("2026-11-24 16:10:00"),
        },
        {
            "symbol": "600000.SH", "market": "SH", "asset_type": "stock",
            "bar_time": pd.Timestamp("2026-11-24 00:00:00+08:00"),
            "open": 10.0, "high": 11.0, "low": 9.8, "close": 10.9,
            "volume": 110.0, "amount": 1199.0, "dividend_type": "none",
            "source": "xtquant", "ingested_at": pd.Timestamp("2026-11-24 16:11:00"),
        },
    ])
    with pytest.raises(ValueError, match="tushare"):
        store.write_bars(incoming, period="1d")
    assert conn.upserts == []
    assert len(conn.rows) == 1
    assert conn.rows[0]["source"] == "tushare"

    # Separate period without foreign source succeeds, normalizes Shanghai wall clock, and deduplicates.
    written = store.write_bars(incoming, period="1m")
    assert written == 1
    assert len(conn.upserts) == 1
    assert conn.upserts[0]["bar_time"].tolist() == [pd.Timestamp("2026-11-24 00:00:00")]
    assert conn.upserts[0]["close"].tolist() == [10.9]


def test_tushare_sync_config_uses_tushare_env_and_isolated_default_dir(monkeypatch):
    monkeypatch.delenv("TUSHARE_DUCKDB_DIR", raising=False)
    monkeypatch.delenv("DUCKDB_DIR", raising=False)
    monkeypatch.setenv("TUSHARE_TIMEOUT_SECONDS", "17.5")
    monkeypatch.setenv("TUSHARE_SYNC_BATCH_SIZE", "64")
    monkeypatch.setenv("TUSHARE_SYNC_START_DATE", "20180101")
    monkeypatch.setenv("TUSHARE_SYNC_OVERLAP_DAYS", "5")
    monkeypatch.setenv("TUSHARE_SYNC_DIVIDEND_TYPE", "front")

    cfg = SyncConfig.from_env(data_source="tushare", tushare_token="explicit-ts-token")
    assert cfg.data_source == "tushare"
    assert cfg.expected_source_name == "tushare"
    assert cfg.tushare_token == "explicit-ts-token"
    assert cfg.duckdb_dir == Path("data/tushare")
    assert cfg.timeout == 17.5
    assert cfg.batch_size == 64
    assert cfg.qmt_start_date == "20180101"
    assert cfg.overlap_days == 5
    assert cfg.dividend_type == "front"

    monkeypatch.setenv("DUCKDB_DIR", "/tmp/legacy-tushare-duckdb")
    assert SyncConfig.from_env(data_source="tushare").duckdb_dir == Path("/tmp/legacy-tushare-duckdb")


def test_tushare_sync_client_handles_stock_etf_units_adj_and_sectors():
    class FakePro:
        def stock_basic(self, **kwargs):
            if kwargs.get("ts_code") == "510300.SH":
                return pd.DataFrame()
            if kwargs.get("ts_code") == "600000.SH":
                return pd.DataFrame([{"ts_code": "600000.SH", "name": "浦发银行", "list_date": "19991110"}])
            return pd.DataFrame([
                {"ts_code": "600000.SH", "name": "浦发银行", "list_date": "19991110"},
                {"ts_code": "430047.BJ", "name": "诺思兰德", "list_date": "20201124"},
            ])

        def etf_basic(self, **kwargs):
            return pd.DataFrame([{"ts_code": "510300.SH", "csname": "沪深300ETF", "list_date": "20120528"}])

        def daily(self, **kwargs):
            return pd.DataFrame([{
                "ts_code": kwargs["ts_code"], "trade_date": "20261124",
                "open": 10.0, "high": 11.0, "low": 9.8, "close": 10.5,
                "vol": 12.0, "amount": 126.0,
            }])

        def fund_daily(self, **kwargs):
            return pd.DataFrame([
                {"ts_code": kwargs["ts_code"], "trade_date": "20261123", "open": 4.0, "high": 4.0, "low": 4.0, "close": 4.0, "vol": 10.0, "amount": 40.0},
                {"ts_code": kwargs["ts_code"], "trade_date": "20261124", "open": 2.0, "high": 2.0, "low": 2.0, "close": 2.0, "vol": 20.0, "amount": 40.0},
            ])

        def fund_adj(self, **kwargs):
            return pd.DataFrame([
                {"ts_code": kwargs["ts_code"], "trade_date": "20261123", "adj_factor": 1.0},
                {"ts_code": kwargs["ts_code"], "trade_date": "20261124", "adj_factor": 2.0},
            ])

    client = TushareSyncClient(pro_client=FakePro())
    assert client.sector_list(allow_fallback=True) == ["沪深A股", "北证A股", "沪深ETF", "沪深指数"]
    assert client.stock_list_in_sector("沪深A股") == ["600000.SH"]
    assert client.stock_list_in_sector("北证A股") == ["430047.BJ"]
    assert client.stock_list_in_sector("沪深ETF") == ["510300.SH"]
    assert client.instrument_detail("600000.SH")["OpenDate"] == "19991110"
    assert client.instrument_detail("510300.SH")["OpenDate"] == "20120528"

    stock_bars = client.market_bars(["600000.SH"], "20261124", "20261124", period="1d", dividend_type="none")["600000.SH"]
    assert stock_bars.attrs["source"] == "tushare"
    assert stock_bars["volume"].tolist() == [1200.0]
    assert stock_bars["amount"].tolist() == [126000.0]
    assert stock_bars["bar_time"].tolist() == [pd.Timestamp("2026-11-24 00:00:00")]

    etf_bars = client.market_bars(["510300.SH"], "20261123", "20261124", period="1d", dividend_type="front")["510300.SH"]
    assert etf_bars["close"].tolist() == [2.0, 2.0]

    with pytest.raises(Exception, match="Tick"):
        client.market_bars(["600000.SH"], "20261124", "20261124", period="tick")


def test_cli_tushare_source_and_bidirectional_source_isolation(monkeypatch, tmp_path, capsys):
    class FakePro:
        def stock_basic(self, **kwargs):
            return pd.DataFrame([{"ts_code": "600000.SH", "name": "浦发银行", "list_date": "19991110"}])

        def daily(self, **kwargs):
            return pd.DataFrame([{
                "ts_code": "600000.SH", "trade_date": "20261124",
                "open": 10.0, "high": 11.0, "low": 9.8, "close": 10.5,
                "vol": 10.0, "amount": 105.0,
            }])

    created_tokens = []

    def fake_ts_factory(*, token=None, timeout=30.0):
        created_tokens.append((token, timeout))
        return TushareSyncClient(token=token, timeout=timeout, pro_client=FakePro())

    monkeypatch.setenv("TUSHARE_TIMEOUT_SECONDS", "17.5")
    monkeypatch.setattr(sync, "TushareSyncClient", fake_ts_factory)

    assert sync.main(["--data-source", "tushare", "--account-id", "explicit-token", "list-sectors"]) == 0
    assert capsys.readouterr().out.splitlines() == ["沪深A股", "北证A股", "沪深ETF", "沪深指数"]
    assert created_tokens[-1] == ("explicit-token", 17.5)

    assert sync.main([
        "--data-source", "tushare", "--duckdb-dir", str(tmp_path),
        "sync", "--targets", "duckdb", "--asset-types", "stock",
        "--start", "20261124", "--end", "20261124",
    ]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["data_source"] == "tushare"
    assert summary["source"] == "tushare"
    assert summary["bars_by_target"]["duckdb"] == {"stock": 1}

    # Now attempt --data-source qmt against the same DB -> refused, tushare row preserved.
    fake_qmt = Mock(spec=QmtBridgeClient)
    fake_qmt.stock_list_in_sector.return_value = ["600000.SH"]
    fake_qmt.instrument_detail.return_value = {"OpenDate": "19991110"}
    monkeypatch.setattr(sync, "QmtBridgeClient", Mock(return_value=fake_qmt))
    assert sync.main([
        "--data-source", "qmt", "--duckdb-dir", str(tmp_path),
        "sync", "--targets", "duckdb", "--asset-types", "stock",
    ]) == 2
    assert "tushare" in capsys.readouterr().err

    check = DuckDBStore(tmp_path / "stock.duckdb")
    try:
        assert check.connection.execute(
            "SELECT trade_date, close, source FROM daily_bars"
        ).fetchall() == [(date(2026, 11, 24), 10.5, "tushare")]
    finally:
        check.close()

    # Reverse direction: xtquant DB refuses --data-source tushare!
    qmt_dir = tmp_path / "qmt_only"
    qmt_store = DuckDBStore(qmt_dir / "stock.duckdb")
    try:
        qmt_store.initialize()
        qmt_store.connection.execute(
            """
            INSERT INTO daily_bars VALUES (
                '600000.SH', 'SH', 'stock', DATE '2026-11-24',
                10.0, 10.5, 9.9, 10.2, 100.0, 1020.0,
                'none', 'xtquant', TIMESTAMP '2026-11-24 16:05:00'
            )
            """
        )
    finally:
        qmt_store.close()

    assert sync.main([
        "--data-source", "tushare", "--duckdb-dir", str(qmt_dir),
        "sync", "--targets", "duckdb", "--asset-types", "stock",
    ]) == 2
    assert "xtquant" in capsys.readouterr().err
