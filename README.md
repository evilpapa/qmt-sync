# qmt-sync

独立的 Big QMT 行情同步与收盘归档项目，直接依赖上层同级目录的 `../bigqmt-adapter`，不依赖 `stock-backtrader-webapp`。

## 功能组成

1. **Big QMT 1 分钟收盘归档（`qmt-minute-sync` / `python -m qmt_sync.minute_archive`）**
   - 每日北京时间 16:00 后通过 Big QMT 桥接（`subscribe=False`、`fill_data=False`）归档沪深京 A 股不复权 `1m` 数据。
   - 逐股核对交易时段、重复键、OHLC、成交量/成交额，并与 QMT 日线对账；仅日线确认零成交且带停牌标志的股票允许无分钟线，名单写入 Parquet 元数据。
   - 遇到 QMT 内存不足（`BridgeCapacityError`）自动二分请求；整批零成交占位日线拒绝入库；带 SQLite 断点续传、写后回读校验、`.previous-*` 原文件保留与 `fsync` 原子发布。
   - 默认输出目录：`data/tick_1m_parquet`（实际可软链至 `/data3/stock_data/stk_mins_1m/`），状态目录：`data/qmt_minute_sync`。

2. **DuckDB / KDB-X 行情同步（`qmt-market-sync` / `python -m qmt_sync.duckdb.sync`）**
   - `check`：检查 DuckDB 文件、CLI 与 KDB-X 端口连通性。
   - `list-sectors`：读取 QMT 可用板块列表。
   - `sync`：按 `src/qmt_sync/duckdb/universe.yaml` 发现证券并同步日线至分资产 DuckDB，或同步 `1d`/`1m`/`tick` 至 KDB-X（需可选依赖 `kdb` / `pykx`）。

3. **QMT 单标的检查与导出工具（`qmt_sync.tutor`）**
   - `qmt-fetch-history`：拉取单只证券历史日线并导出 CSV / HDF5。
   - `qmt-instrument-detail`：查询单只证券合约详情 JSON。
   - `qmt-local-data`：只读查询 QMT 本地缓存数据（不触发下载）。

## 安装与开发

```bash
uv sync
uv run pytest -q
```

如需 KDB-X 或 HDF5 支持：

```bash
uv sync --extra kdb --extra hdf5
```

## 用户级 systemd 定时归档

```bash
systemctl --user link "$PWD/deploy/systemd/qmt-minute-sync@.service" \
  "$PWD/deploy/systemd/qmt-minute-sync@.timer"
instance=$(systemd-escape --path "$PWD")
systemctl --user enable --now "qmt-minute-sync@$instance.timer"
journalctl --user -u "qmt-minute-sync@$instance.service" -f
```

手动单日补归档：

```bash
.venv/bin/qmt-minute-sync --date YYYY-MM-DD
```
