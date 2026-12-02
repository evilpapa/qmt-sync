# qmt-sync

独立的 Big QMT 行情同步与收盘归档项目，直接依赖上层同级目录的 `../bigqmt-adapter`，不依赖 `stock-backtrader-webapp`。

## 功能组成

1. **Big QMT 1 分钟收盘归档（`qmt-minute-sync` / `python -m qmt_sync.minute_archive`）**
   - 每日北京时间 16:00 后通过 Big QMT 桥接（`subscribe=False`、`fill_data=False`）归档沪深京 A 股不复权 `1m` 数据。
   - 逐股核对交易时段、重复键、OHLC、成交量/成交额，并与 QMT 日线对账；仅日线确认零成交且带停牌标志的股票允许无分钟线，名单写入 Parquet 元数据。
   - 遇到 QMT 内存不足（`BridgeCapacityError`）自动二分请求；整批零成交占位日线拒绝入库；带 SQLite 断点续传、写后回读校验、`.previous-*` 原文件保留与 `fsync` 原子发布。
   - 默认输出目录：`data/tick_1m_parquet`（实际可软链至 `/data3/stock_data/stk_mins_1m/`），状态目录：`data/qmt_minute_sync`。

2. **DuckDB / KDB-X 行情同步（`qmt-market-sync` / `python -m qmt_sync.duckdb.sync`）**
   - 统一承接原 `stock-backtrader-webapp` 下的 DuckDB / KDB-X 同步能力，通过 `--data-source qmt|tushare`（或环境变量 `SYNC_DATA_SOURCE`）显式选择数据源，不依赖 `stock-backtrader-webapp`。
   - `check`：检查 DuckDB 文件、CLI 与 KDB-X 端口连通性。
   - `list-sectors`：读取所选数据源的可用板块列表（QMT 模式支持 `allow_fallback=True`）。
   - `sync`：按 `src/qmt_sync/duckdb/universe.yaml` 发现证券并同步日线至分资产 DuckDB，或同步 `1d`/`1m`/`tick` 至 KDB-X（需可选依赖 `kdb` / `pykx`；`tushare` 模式需可选依赖 `uv sync --extra tushare`）。
   - **默认路径、环境变量与双向来源隔离**：

| `--data-source` | 数据源 (`source` 字段) | 默认 DuckDB 目录 | 有效环境变量 / 参数 |
| --- | --- | --- | --- |
| `qmt`（默认） | Big QMT / XtQuant (`xtquant`) | `data/qmt` | `QMT_DUCKDB_DIR`、`QMT_TIMEOUT_SECONDS`、`QMT_SYNC_*`、`--duckdb-dir` |
| `tushare` | Tushare Pro (`tushare`) | `data/tushare`（兼容 `TUSHARE_DUCKDB_DIR` / `DUCKDB_DIR`） | `TUSHARE_TOKEN`、`TUSHARE_TIMEOUT_SECONDS`、`TUSHARE_SYNC_*`、`--tushare-token` / `--account-id`、`--duckdb-dir` |

   - **时区安全与双向防混源**：日线 `trade_date` 统一规范为 `Asia/Shanghai` 原生 `DATE`（不受 DuckDB `Asia/Shanghai` / `UTC` 会话时区影响），同批重复主键按 `keep="last"` 去重；DuckDB `daily_bars` 与 KDB-X `market_bars` 写入前强制校验来源兼容性（`xtquant` 与 `tushare` 互相拒绝写入对方历史库）。如需继续维护原有 `../stock-backtrader-webapp/data/*.duckdb` 中的 `tushare` 库，请显式执行 `qmt-market-sync --data-source tushare --duckdb-dir ../stock-backtrader-webapp/data sync`。
   - **桥接配置迁移**：在 `qmt-sync` 工作目录下运行 QMT 同步/归档时，请确保独立的 `.env` / `bigqmt_signal_trader_client_config.py` 或用户级 `systemd` 环境已配置预期的 Big QMT 桥接地址与账户，避免静默回退到 `bigqmt-adapter` 内的默认配置。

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

- `qmt-minute-sync@.service` 默认以 `Environment=PYTHONPATH=%f` 与 `--preserve-existing` 运行：定时任务只发布新分区，遇到已存在但未通过本任务校验的生产分区时跳过覆写并保留 `state.sqlite3` 中的 `pending`/`batch` 积压待人工确认。
- 手动单日补归档（仅在人工确认允许发布/覆盖时省略 `--preserve-existing`）：

```bash
.venv/bin/qmt-minute-sync --date YYYY-MM-DD
```
