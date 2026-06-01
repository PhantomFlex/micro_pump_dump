# Micro Pump Dump Bot

Async CCXT.Pro paper-trading bot for scanning crypto perpetual markets,
warming microstructure baselines, and testing pump/dump entry logic with a
local web dashboard.

Real exchange orders are not implemented yet. The current execution layer
simulates market/IOC fills, partial fills, rejects, latency cancels, slippage,
fees, funding, margin, realized/unrealized PnL, cooldowns, and position state.

## Architecture

- `BroadMarketScanner` watches many tickers and ranks `pump` and `dump`
  candidates.
- `WarmPoolManager` keeps deep streams warm for the top warm-pool symbols, but
  enables entries only for the smaller hotlist.
- `StreamManager` owns CCXT.Pro trades, order book, and liquidation streams.
- `MetricsCalculator` builds rolling speed, CVD, OBI, liquidation, baseline,
  and stream-freshness snapshots.
- `ExecutionEngine` evaluates long/short signals and simulates order lifecycle,
  slippage, fees, funding, PnL, and exit handling.
- `PaperAccount` tracks balance, equity, available margin, realized PnL, and
  unrealized PnL across all hot symbols.
- `RiskManager` enforces shared open-position and cooldown limits.
- `StateStore` persists cooldowns, mock positions, PnL, trade history, and
  health counters.
- `DashboardServer` serves the local paper-trading web interface from the state
  and JSONL event logs.
- `ReplayRunner` replays JSONL/CSV WebSocket-like events through the same
  metrics and execution stack.

## Install

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

`ccxt.pro` is provided by the regular `ccxt>=4.0.0` package from PyPI. Do not
install the old standalone `ccxtpro` package or the deprecated private git
package. See `docs/INSTALL_CCXT_PRO.md` for the exact install notes.

## Paper Trading Scanner

```powershell
python .\micro_pump_dump_bot.py --mode paper --exchange bybit --quote USDT --amount 0.1 --state-path state\bot_state.json
```

Open the dashboard at:

```text
http://127.0.0.1:8765
```

The dashboard shows scanner candidates, hotlist, warm pool state, open entries
and exits, realized and unrealized PnL, trade history, balance/equity, health,
and recent structured events.

Useful tuning flags:

- `--max-markets 150`
- `--hotlist-size 5`
- `--warm-pool-size 30`
- `--baseline-seconds 300`
- `--require-liquidation-spike`
- `--liquidation-confidence-boost 0.85`
- `--max-entry-slippage-bps 25`
- `--max-stream-staleness-seconds 5`
- `--market-min-amount`, `--market-min-notional`, `--market-amount-step`,
  `--market-price-tick`, `--market-contract-size`
- `--taker-fee-bps`, `--funding-bps-per-hour`
- `--initial-balance`, `--paper-leverage`, `--maintenance-margin-bps`
- `--log-path logs\bot.log`, `--event-log-path logs\events.jsonl`
- `--web-host 127.0.0.1`, `--web-port 8765`, `--no-web`

## Single Symbol Mode

```powershell
python .\micro_pump_dump_bot.py --mode single --exchange bybit --symbol SOL/USDT:USDT --amount 0.1
```

## Replay Mode

Replay accepts JSONL or CSV rows with `type`, `symbol`, timestamp
(`received_at`, `timestamp`, or `ts`), and event fields.

Supported event types:

- `trade`: `side`, `amount`, `price`
- `order_book` / `book` / `l2`: `bids`, `asks`
- `liquidation`: `side`, `amount`, `price`

Example JSONL row:

```json
{"type":"trade","symbol":"SOL/USDT:USDT","timestamp":1710000000.1,"side":"buy","amount":3.2,"price":142.15}
```

Run:

```powershell
python .\micro_pump_dump_bot.py --mode replay --symbol SOL/USDT:USDT --replay-file data\events.jsonl --baseline-seconds 60 --replay-direction pump
```

## Config File

All CLI destinations can be placed in a JSON config file. CLI arguments still
override config values.

```powershell
python .\micro_pump_dump_bot.py --config config.example.json
```

## Next Layer

The code is now shaped for paper trading and a web interface. The next natural
steps are:

- exchange-specific rule loading from `load_markets()`;
- stronger paper account reconciliation against exchange tick/mark data;
- dashboard controls for config changes and manual pause/resume;
- richer replay datasets and reports.
