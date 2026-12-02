from unittest.mock import Mock

import pandas as pd
import pytest

from qmt_sync.bridge import QmtBridgeClient
from qmt_sync.errors import QmtSyncError
from qmt_sync.tutor import (
    fetch_000001_history,
    get_000001_instrument_detail,
    get_000001_local_data,
)


@pytest.mark.parametrize("outcome", ["bars", "empty", "query_failure"])
@pytest.mark.parametrize("borrowed", [False, True])
def test_history_tutorial_closes_only_owned_client(outcome, borrowed, monkeypatch):
    client = Mock(spec=QmtBridgeClient)
    factory = Mock(return_value=client)
    monkeypatch.setattr(fetch_000001_history, "QmtBridgeClient", factory)
    failure = RuntimeError("history query failed")
    frame = pd.DataFrame({"date": ["20240103", "20240102"], "close": [12.0, 11.0]})
    client.daily_bars.return_value = {"000001.SZ": frame} if outcome == "bars" else {}
    if outcome == "query_failure":
        client.daily_bars.side_effect = failure
    kwargs = {
        "start": "20240101",
        "end": "20240103",
        "dividend_type": "front",
        "download_missing": True,
        "timeout": 3.0,
        "qmt": client if borrowed else None,
    }

    if outcome == "bars":
        result = fetch_000001_history.fetch_history("000001", **kwargs)
        assert result.to_dict("list") == {"date": ["20240102", "20240103"], "close": [11.0, 12.0]}
    elif outcome == "empty":
        with pytest.raises(QmtSyncError, match="Big QMT 未返回 000001.SZ 的历史数据"):
            fetch_000001_history.fetch_history("000001", **kwargs)
    else:
        with pytest.raises(RuntimeError) as raised:
            fetch_000001_history.fetch_history("000001", **kwargs)
        assert raised.value is failure

    client.daily_bars.assert_called_once_with(
        ["000001.SZ"], "20240101", "20240103", dividend_type="front", download_missing=True,
    )
    if borrowed:
        factory.assert_not_called()
        client.close.assert_not_called()
    else:
        factory.assert_called_once_with(timeout=3.0)
        client.close.assert_called_once_with()


@pytest.mark.parametrize("query_failed", [False, True])
def test_instrument_detail_tutorial_closes_wrapper(query_failed, monkeypatch):
    sdk = object()
    client = Mock(spec=QmtBridgeClient)
    factory = Mock(return_value=client)
    monkeypatch.setattr(get_000001_instrument_detail, "QmtBridgeClient", factory)
    detail = {"InstrumentName": "模拟证券"}
    failure = RuntimeError("detail query failed")
    client.instrument_detail.return_value = detail
    if query_failed:
        client.instrument_detail.side_effect = failure
        with pytest.raises(QmtSyncError, match="QMT get_instrument_detail 请求失败") as raised:
            get_000001_instrument_detail.fetch_instrument_detail("000001", is_detail=False, timeout=4.0, xtdata_client=sdk)
        assert raised.value.__cause__ is failure
    else:
        result = get_000001_instrument_detail.fetch_instrument_detail("000001", is_detail=False, timeout=4.0, xtdata_client=sdk)
        assert result is detail

    factory.assert_called_once_with(timeout=4.0, xtdata_client=sdk)
    client.instrument_detail.assert_called_once_with("000001.SZ", is_detail=False)
    client.close.assert_called_once_with()


@pytest.mark.parametrize("query_failed", [False, True])
def test_local_data_tutorial_closes_wrapper(query_failed, monkeypatch):
    sdk = object()
    client = Mock(spec=QmtBridgeClient)
    factory = Mock(return_value=client)
    monkeypatch.setattr(get_000001_local_data, "QmtBridgeClient", factory)
    raw = {"000001.SZ": [{"close": 10}]}
    failure = RuntimeError("local query failed")
    client.local_data.return_value = raw
    kwargs = {
        "fields": ["close"], "period": "5m", "start": "20240101", "end": "20240103",
        "count": 3, "dividend_type": "back", "fill_data": True, "data_dir": "local-cache",
        "timeout": 5.0, "xtdata_client": sdk,
    }
    params = {
        "field_list": ["close"], "stock_list": ["000001.SZ"], "period": "5m",
        "start_time": "20240101", "end_time": "20240103", "count": 3,
        "dividend_type": "back", "fill_data": True, "data_dir": "local-cache",
    }
    if query_failed:
        client.local_data.side_effect = failure
        with pytest.raises(QmtSyncError, match="QMT get_local_data 请求失败") as raised:
            get_000001_local_data.get_local_data("000001", **kwargs)
        assert raised.value.__cause__ is failure
    else:
        result = get_000001_local_data.get_local_data("000001", **kwargs)
        assert result == {"stock_code": "000001.SZ", "params": params, "data": raw}

    factory.assert_called_once_with(timeout=5.0, xtdata_client=sdk)
    client.local_data.assert_called_once_with(**params)
    client.close.assert_called_once_with()
