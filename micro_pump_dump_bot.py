"""
Async microstructure momentum/pump bot for crypto markets.

The bot consumes real-time CCXT.Pro WebSocket streams and trades in mock mode
by default. It is intentionally safe to run against live market data because
ExecutionEngine only logs simulated orders unless you replace _send_order().

Python: 3.10+
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import csv
import json
import logging
import math
import os
import statistics
import threading
import time
import uuid
from collections import deque
from dataclasses import asdict, dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Awaitable, Callable, Deque, Iterable, Optional


LOGGER = logging.getLogger("micro_pump_dump")


def monotonic_now() -> float:
    try:
        return asyncio.get_running_loop().time()
    except RuntimeError:
        return time.monotonic()


def load_json_file(path: Optional[str]) -> dict[str, Any]:
    if not path:
        return {}
    with open(path, "r", encoding="utf-8") as file:
        payload = json.load(file)
    if not isinstance(payload, dict):
        raise ValueError(f"Config file must contain a JSON object: {path}")
    return payload


@dataclass(frozen=True)
class TradeTick:
    received_at: float
    exchange_ts: Optional[int]
    side: str
    amount: float
    price: Optional[float]


@dataclass(frozen=True)
class LiquidationTick:
    received_at: float
    exchange_ts: Optional[int]
    side: str
    amount: float
    price: Optional[float]


@dataclass(frozen=True)
class MetricsSnapshot:
    now: float
    speed_3s: float
    cvd_3s: float
    cvd_1s: float
    tape_volume_3s: float
    obi_top5: float
    liquidation_spike: bool
    liquidation_short_spike: bool
    liquidation_long_spike: bool
    liquidation_short_volume_3s: float
    liquidation_long_volume_3s: float
    median_speed: Optional[float]
    median_obi: Optional[float]
    baseline_ready: bool
    trade_age_seconds: Optional[float]
    order_book_age_seconds: Optional[float]
    liquidation_age_seconds: Optional[float]


@dataclass
class Position:
    side: str
    amount: float
    entry_time: float
    entry_speed: float
    entry_price: Optional[float]
    entry_fee: float = 0.0
    entry_order_id: Optional[str] = None


@dataclass(frozen=True)
class TickerSample:
    received_at: float
    last: Optional[float]
    bid: Optional[float]
    ask: Optional[float]
    base_volume: Optional[float]
    quote_volume: Optional[float]


@dataclass(frozen=True)
class CandidateSnapshot:
    symbol: str
    direction: str
    score: float
    relative_volume_acceleration: float
    tape_speed_zscore: float
    short_return: float
    spread_quality: float
    book_pressure: float
    quote_volume: float
    spread_bps: float


@dataclass(frozen=True)
class MarketRules:
    min_amount: float = 0.0
    min_notional: float = 0.0
    amount_step: float = 0.0
    price_tick: float = 0.0
    contract_size: float = 1.0

    def normalize_amount(self, amount: float) -> float:
        if self.amount_step <= 0:
            return amount
        steps = math.floor(amount / self.amount_step)
        return max(0.0, steps * self.amount_step)

    def normalize_price(self, price: Optional[float]) -> Optional[float]:
        if price is None or self.price_tick <= 0:
            return price
        ticks = round(price / self.price_tick)
        return max(self.price_tick, ticks * self.price_tick)

    def validate_order(self, *, amount: float, price: Optional[float]) -> Optional[str]:
        if amount <= 0:
            return "amount_not_positive"
        if self.min_amount > 0 and amount < self.min_amount:
            return "below_min_amount"
        if price is not None and self.min_notional > 0:
            notional = amount * price * max(self.contract_size, 1e-12)
            if notional < self.min_notional:
                return "below_min_notional"
        return None


@dataclass(frozen=True)
class ExecutionCosts:
    taker_fee_bps: float = 6.0
    funding_bps_per_hour: float = 0.0

    def fee(self, *, amount: float, price: Optional[float]) -> float:
        if price is None:
            return 0.0
        return amount * price * self.taker_fee_bps / 10_000.0

    def funding(self, *, amount: float, price: Optional[float], held_seconds: float, side: str) -> float:
        if price is None or held_seconds <= 0:
            return 0.0
        signed_rate = self.funding_bps_per_hour / 10_000.0 * held_seconds / 3600.0
        direction = 1.0 if side == "long" else -1.0
        return amount * price * signed_rate * direction


@dataclass
class OrderResult:
    order_id: str
    status: str
    side: str
    requested_amount: float
    filled_amount: float
    average_price: Optional[float]
    fee: float
    slippage_bps: Optional[float]
    reason: Optional[str] = None
    latency_ms: float = 0.0


@dataclass
class TradeRecord:
    symbol: str
    side: str
    amount: float
    entry_time: float
    exit_time: float
    entry_price: Optional[float]
    exit_price: Optional[float]
    gross_pnl: float
    fees: float
    funding: float
    net_pnl: float
    reason: str


class EventJournal:
    """Append-only JSONL journal for entries, exits, orders, and dashboard events."""

    def __init__(self, path: Optional[str]) -> None:
        self.path = Path(path) if path else None
        self._lock = threading.Lock()
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, event_type: str, **payload: Any) -> None:
        if self.path is None:
            return
        record = {
            "ts": time.time(),
            "type": event_type,
            **payload,
        }
        try:
            with self._lock:
                with open(self.path, "a", encoding="utf-8") as file:
                    file.write(json.dumps(record, sort_keys=True, default=str) + "\n")
        except Exception:
            LOGGER.exception("could not write event journal path=%s", self.path)

    def tail(self, limit: int = 200) -> list[dict[str, Any]]:
        if self.path is None or not self.path.exists():
            return []
        try:
            with open(self.path, "r", encoding="utf-8") as file:
                lines = deque(file, maxlen=max(1, limit))
        except Exception:
            LOGGER.exception("could not read event journal path=%s", self.path)
            return []
        events: list[dict[str, Any]] = []
        for line in lines:
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                events.append(payload)
        return events


@dataclass
class PaperAccount:
    initial_balance: float = 1_000.0
    leverage: float = 3.0
    maintenance_margin_bps: float = 50.0
    cash_balance: Optional[float] = None
    closed_realized_pnl: float = 0.0
    fees_paid: float = 0.0
    funding_paid: float = 0.0

    def __post_init__(self) -> None:
        if self.cash_balance is None:
            self.cash_balance = self.initial_balance
        self.leverage = max(self.leverage, 1e-9)

    def record_entry(self, fee: float) -> None:
        self.cash_balance = float(self.cash_balance or 0.0) - fee
        self.fees_paid += fee

    def record_exit(self, trade: TradeRecord, *, entry_fee: float) -> None:
        exit_fee = max(0.0, trade.fees - entry_fee)
        self.cash_balance = float(self.cash_balance or 0.0) + trade.gross_pnl - exit_fee - trade.funding
        self.closed_realized_pnl += trade.net_pnl
        self.fees_paid += exit_fee
        self.funding_paid += trade.funding

    def import_state(self, state: dict[str, Any]) -> None:
        if not isinstance(state, dict):
            return
        self.initial_balance = float(state.get("initial_balance", self.initial_balance))
        self.leverage = max(float(state.get("leverage", self.leverage)), 1e-9)
        self.maintenance_margin_bps = float(
            state.get("maintenance_margin_bps", self.maintenance_margin_bps)
        )
        self.cash_balance = float(state.get("cash_balance", self.cash_balance or self.initial_balance))
        self.closed_realized_pnl = float(state.get("closed_realized_pnl", self.closed_realized_pnl))
        self.fees_paid = float(state.get("fees_paid", self.fees_paid))
        self.funding_paid = float(state.get("funding_paid", self.funding_paid))

    def export_state(self) -> dict[str, Any]:
        return {
            "initial_balance": self.initial_balance,
            "cash_balance": float(self.cash_balance or 0.0),
            "closed_realized_pnl": self.closed_realized_pnl,
            "fees_paid": self.fees_paid,
            "funding_paid": self.funding_paid,
            "leverage": self.leverage,
            "maintenance_margin_bps": self.maintenance_margin_bps,
        }

    def snapshot(self, positions: list[dict[str, Any]]) -> dict[str, Any]:
        unrealized_pnl = sum(float(position.get("unrealized_pnl", 0.0)) for position in positions)
        used_margin = sum(float(position.get("initial_margin", 0.0)) for position in positions)
        maintenance_margin = sum(
            float(position.get("maintenance_margin", 0.0)) for position in positions
        )
        cash = float(self.cash_balance or 0.0)
        equity = cash + unrealized_pnl
        return {
            **self.export_state(),
            "unrealized_pnl": unrealized_pnl,
            "equity": equity,
            "used_margin": used_margin,
            "maintenance_margin": maintenance_margin,
            "available_balance": equity - used_margin,
            "total_pnl": equity - self.initial_balance,
            "total_pnl_pct": (
                (equity - self.initial_balance) / self.initial_balance * 100.0
                if self.initial_balance
                else 0.0
            ),
            "open_positions": len(positions),
        }

    def enrich_position(
        self,
        *,
        symbol: str,
        position: Position,
        mark_price: Optional[float],
        last_price: Optional[float],
    ) -> dict[str, Any]:
        price = mark_price if mark_price is not None else last_price
        entry_price = position.entry_price
        if entry_price is None or price is None:
            unrealized_pnl = 0.0
            notional = 0.0
        elif position.side == "long":
            unrealized_pnl = (price - entry_price) * position.amount
            notional = price * position.amount
        else:
            unrealized_pnl = (entry_price - price) * position.amount
            notional = price * position.amount
        initial_margin = notional / self.leverage if notional > 0 else 0.0
        maintenance_margin = notional * self.maintenance_margin_bps / 10_000.0
        return {
            **asdict(position),
            "symbol": symbol,
            "mark_price": price,
            "last_price": last_price,
            "unrealized_pnl": unrealized_pnl,
            "notional": notional,
            "initial_margin": initial_margin,
            "maintenance_margin": maintenance_margin,
            "roe_pct": (unrealized_pnl / initial_margin * 100.0) if initial_margin else 0.0,
        }


@dataclass
class HealthMonitor:
    started_wall_time: float = field(default_factory=time.time)
    counters: dict[str, int] = field(default_factory=dict)
    gauges: dict[str, float] = field(default_factory=dict)
    blocked_entries: dict[str, int] = field(default_factory=dict)
    reconnects: dict[str, int] = field(default_factory=dict)

    def increment(self, key: str, amount: int = 1) -> None:
        self.counters[key] = self.counters.get(key, 0) + amount

    def block(self, reason: str) -> None:
        self.blocked_entries[reason] = self.blocked_entries.get(reason, 0) + 1

    def reconnect(self, stream_name: str) -> None:
        self.reconnects[stream_name] = self.reconnects.get(stream_name, 0) + 1

    def set_gauge(self, key: str, value: float) -> None:
        self.gauges[key] = value

    def snapshot(self) -> dict[str, Any]:
        return {
            "uptime_seconds": time.time() - self.started_wall_time,
            "counters": dict(self.counters),
            "gauges": dict(self.gauges),
            "blocked_entries": dict(self.blocked_entries),
            "reconnects": dict(self.reconnects),
        }


class StateStore:
    def __init__(self, path: Optional[str]) -> None:
        self.path = Path(path) if path else None
        self.state: dict[str, Any] = {}
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.state = self.load()

    def load(self) -> dict[str, Any]:
        if self.path is None or not self.path.exists():
            return {}
        try:
            with open(self.path, "r", encoding="utf-8") as file:
                payload = json.load(file)
        except Exception:
            LOGGER.exception("could not load state file path=%s", self.path)
            return {}
        return payload if isinstance(payload, dict) else {}

    def save(self, state: dict[str, Any]) -> None:
        if self.path is None:
            return
        tmp_path = self.path.with_suffix(self.path.suffix + ".tmp")
        with open(tmp_path, "w", encoding="utf-8") as file:
            json.dump(state, file, indent=2, sort_keys=True)
        os.replace(tmp_path, self.path)
        self.state = state


class DashboardServer:
    def __init__(
        self,
        *,
        state_path: str,
        event_log_path: Optional[str],
        host: str,
        port: int,
    ) -> None:
        self.state_path = Path(state_path)
        self.event_journal = EventJournal(event_log_path)
        self.host = host
        self.port = port
        self._server: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        dashboard = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                if self.path in {"/", "/index.html"}:
                    self._send(200, "text/html; charset=utf-8", dashboard._html().encode("utf-8"))
                    return
                if self.path == "/api/state":
                    self._send_json(dashboard._state())
                    return
                if self.path == "/api/events":
                    self._send_json({"events": dashboard.event_journal.tail(250)})
                    return
                self._send_json({"error": "not_found"}, status=404)

            def log_message(self, format: str, *args: Any) -> None:
                LOGGER.debug("dashboard %s", format % args)

            def _send_json(self, payload: dict[str, Any], status: int = 200) -> None:
                self._send(
                    status,
                    "application/json; charset=utf-8",
                    json.dumps(payload, sort_keys=True, default=str).encode("utf-8"),
                )

            def _send(self, status: int, content_type: str, body: bytes) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self._server = ThreadingHTTPServer((self.host, self.port), Handler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="dashboard-http",
            daemon=True,
        )
        self._thread.start()
        LOGGER.warning("dashboard listening http://%s:%d", self.host, self.port)

    def stop(self) -> None:
        if self._server is None:
            return
        self._server.shutdown()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._server = None
        self._thread = None

    def _state(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {"status": "waiting_for_state", "state_path": str(self.state_path)}
        try:
            with open(self.state_path, "r", encoding="utf-8") as file:
                payload = json.load(file)
        except Exception as exc:
            return {"status": "error", "error": str(exc), "state_path": str(self.state_path)}
        return payload if isinstance(payload, dict) else {"status": "invalid_state"}

    def _html(self) -> str:
        return DASHBOARD_HTML


DASHBOARD_HTML = r"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Micro Pump Dump Paper Trading</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #111417;
      --panel: #191f24;
      --panel-2: #20272d;
      --text: #eef3f2;
      --muted: #9aa7a2;
      --line: #303941;
      --green: #43d17a;
      --red: #ff6464;
      --amber: #f0b94e;
      --cyan: #68d8ff;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font: 14px/1.45 ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding: 18px 22px;
      border-bottom: 1px solid var(--line);
      background: #14191d;
      position: sticky;
      top: 0;
      z-index: 2;
    }
    h1 { margin: 0; font-size: 18px; font-weight: 700; letter-spacing: 0; }
    main { padding: 18px; display: grid; gap: 18px; }
    .grid { display: grid; grid-template-columns: repeat(12, minmax(0, 1fr)); gap: 14px; }
    .span-3 { grid-column: span 3; }
    .span-4 { grid-column: span 4; }
    .span-6 { grid-column: span 6; }
    .span-8 { grid-column: span 8; }
    .span-12 { grid-column: span 12; }
    section, .metric {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      min-width: 0;
    }
    section { overflow: hidden; }
    .metric { padding: 14px; }
    .label { color: var(--muted); font-size: 12px; }
    .value { font-size: 24px; font-weight: 760; margin-top: 3px; overflow-wrap: anywhere; }
    .pos { color: var(--green); }
    .neg { color: var(--red); }
    .flat { color: var(--text); }
    .section-head {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 12px;
      padding: 12px 14px;
      border-bottom: 1px solid var(--line);
      background: var(--panel-2);
    }
    h2 { margin: 0; font-size: 13px; text-transform: uppercase; color: var(--muted); letter-spacing: .08em; }
    table { width: 100%; border-collapse: collapse; table-layout: fixed; }
    th, td { padding: 9px 10px; border-bottom: 1px solid var(--line); text-align: left; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    th { color: var(--muted); font-size: 12px; font-weight: 600; }
    tr:last-child td { border-bottom: 0; }
    .pill { display: inline-flex; align-items: center; min-height: 22px; padding: 2px 8px; border-radius: 999px; background: #263039; color: var(--cyan); font-size: 12px; }
    .pill.hot { color: var(--green); }
    .pill.warn { color: var(--amber); }
    .muted { color: var(--muted); }
    .status { color: var(--muted); font-size: 12px; }
    pre { margin: 0; padding: 12px 14px; max-height: 280px; overflow: auto; color: #d7dfdc; white-space: pre-wrap; }
    @media (max-width: 1000px) {
      .span-3, .span-4, .span-6, .span-8 { grid-column: span 12; }
      header { align-items: flex-start; flex-direction: column; }
      th, td { padding: 8px; }
    }
  </style>
</head>
<body>
  <header>
    <h1>Micro Pump Dump Paper Trading</h1>
    <div class="status" id="status">connecting</div>
  </header>
  <main>
    <div class="grid">
      <div class="metric span-3"><div class="label">Equity</div><div class="value" id="equity">-</div></div>
      <div class="metric span-3"><div class="label">Balance</div><div class="value" id="balance">-</div></div>
      <div class="metric span-3"><div class="label">Unrealized PnL</div><div class="value" id="unrealized">-</div></div>
      <div class="metric span-3"><div class="label">Realized PnL</div><div class="value" id="realized">-</div></div>
    </div>
    <div class="grid">
      <section class="span-8"><div class="section-head"><h2>Scanner</h2><span class="pill" id="scanner-count">0</span></div><div id="scanner"></div></section>
      <section class="span-4"><div class="section-head"><h2>Hotlist</h2><span class="pill hot" id="hot-count">0</span></div><div id="hotlist"></div></section>
      <section class="span-12"><div class="section-head"><h2>Open Positions</h2><span class="pill warn" id="position-count">0</span></div><div id="positions"></div></section>
      <section class="span-12"><div class="section-head"><h2>Trade History</h2><span class="pill" id="trade-count">0</span></div><div id="trades"></div></section>
      <section class="span-6"><div class="section-head"><h2>Health</h2></div><pre id="health">{}</pre></section>
      <section class="span-6"><div class="section-head"><h2>Event Log</h2></div><pre id="events"></pre></section>
    </div>
  </main>
  <script>
    const fmt = (n, d = 2) => Number.isFinite(Number(n)) ? Number(n).toFixed(d) : "-";
    const money = (n) => fmt(n, 4);
    const cls = (n) => Number(n) > 0 ? "pos" : Number(n) < 0 ? "neg" : "flat";
    const table = (cols, rows) => {
      if (!rows || rows.length === 0) return '<pre class="muted">empty</pre>';
      return `<table><thead><tr>${cols.map(c => `<th>${c[0]}</th>`).join("")}</tr></thead><tbody>${rows.map(row => `<tr>${cols.map(c => `<td title="${String(c[1](row) ?? "")}">${c[1](row) ?? ""}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
    };
    async function load() {
      const [stateRes, eventRes] = await Promise.all([fetch("/api/state"), fetch("/api/events")]);
      const state = await stateRes.json();
      const eventPayload = await eventRes.json();
      const error = state.error || (state.dashboard || {}).error;
      const account = state.account || {};
      for (const [id, value] of Object.entries({
        equity: money(account.equity),
        balance: money(account.cash_balance),
        unrealized: money(account.unrealized_pnl),
        realized: money(account.closed_realized_pnl)
      })) {
        const el = document.getElementById(id);
        el.textContent = value;
        el.className = "value " + cls(value);
      }
      const dashboard = state.dashboard || {};
      const scanner = dashboard.scanner_candidates || [];
      const hotlist = dashboard.hotlist || [];
      const positions = dashboard.positions || Object.values(state.positions || {});
      const trades = (state.trade_history || []).slice(-80).reverse();
      document.getElementById("scanner-count").textContent = scanner.length;
      document.getElementById("hot-count").textContent = hotlist.length;
      document.getElementById("position-count").textContent = positions.length;
      document.getElementById("trade-count").textContent = trades.length;
      document.getElementById("scanner").innerHTML = table([
        ["Symbol", r => r.symbol], ["Dir", r => r.direction], ["Score", r => fmt(r.score, 3)],
        ["Ret", r => fmt(Number(r.short_return) * 100, 2) + "%"], ["Vol x", r => fmt(r.relative_volume_acceleration, 2)],
        ["Spread", r => fmt(r.spread_bps, 1) + " bps"]
      ], scanner);
      document.getElementById("hotlist").innerHTML = table([
        ["Symbol", r => r.symbol], ["Dir", r => r.direction], ["Score", r => fmt(r.score, 3)]
      ], hotlist);
      document.getElementById("positions").innerHTML = table([
        ["Symbol", r => r.symbol], ["Side", r => r.side], ["Amt", r => fmt(r.amount, 6)],
        ["Entry", r => money(r.entry_price)], ["Mark", r => money(r.mark_price)],
        ["uPnL", r => money(r.unrealized_pnl)], ["ROE", r => fmt(r.roe_pct, 2) + "%"]
      ], positions);
      document.getElementById("trades").innerHTML = table([
        ["Symbol", r => r.symbol], ["Side", r => r.side], ["Amt", r => fmt(r.amount, 6)],
        ["Entry", r => money(r.entry_price)], ["Exit", r => money(r.exit_price)],
        ["Net PnL", r => money(r.net_pnl)], ["Reason", r => r.reason]
      ], trades);
      document.getElementById("health").textContent = JSON.stringify({
        status: state.status || "unknown",
        error: error || null,
        health: state.health || {}
      }, null, 2);
      document.getElementById("events").textContent = (eventPayload.events || []).slice(-80).reverse().map(e => JSON.stringify(e)).join("\n");
      document.getElementById("status").textContent = error
        ? `${state.status || "error"}: ${error.message || error.type || "scanner failed"}`
        : `state ${state.saved_at ? new Date(state.saved_at * 1000).toLocaleTimeString() : "waiting"}`;
    }
    load().catch(err => document.getElementById("status").textContent = err.message);
    setInterval(() => load().catch(err => document.getElementById("status").textContent = err.message), 2000);
  </script>
</body>
</html>
"""


def build_ccxt_pro_exchange(
    exchange_id: str,
    exchange_options: Optional[dict[str, Any]] = None,
) -> Any:
    try:
        import ccxt.pro as ccxtpro  # type: ignore
    except ImportError:
        try:
            import ccxtpro  # type: ignore
        except ImportError as exc:
            raise RuntimeError(
                "CCXT.Pro is required for live WebSocket streams. Install a package "
                "that provides either `ccxt.pro` or `ccxtpro`."
            ) from exc
    except Exception as exc:
        raise RuntimeError(
            "CCXT.Pro import failed before stream startup. Check your installation."
        ) from exc

    exchange_cls = getattr(ccxtpro, exchange_id, None)
    if exchange_cls is None:
        raise RuntimeError(f"Unknown CCXT.Pro exchange id: {exchange_id}")

    options: dict[str, Any] = {
        "enableRateLimit": True,
        "newUpdates": True,
        "options": {"defaultType": "swap"},
    }
    if exchange_id.lower() == "bybit":
        options["options"].update(
            {
                "defaultType": "swap",
                "defaultSubType": "linear",
                "defaultSettle": "USDT",
                "fetchMarkets": {"types": ["linear"]},
            }
        )
    if exchange_options:
        nested_options = exchange_options.get("options")
        options.update({key: value for key, value in exchange_options.items() if key != "options"})
        if isinstance(nested_options, dict):
            options["options"].update(nested_options)
    return exchange_cls(options)


class StreamManager:
    """Owns CCXT.Pro exchange connections and WebSocket stream tasks."""

    def __init__(
        self,
        exchange_id: str,
        symbol: str,
        trade_queue: asyncio.Queue[TradeTick],
        order_book_queue: asyncio.Queue[dict[str, Any]],
        liquidation_queue: asyncio.Queue[LiquidationTick],
        *,
        order_book_limit: int = 20,
        reconnect_delay: float = 2.0,
        exchange_options: Optional[dict[str, Any]] = None,
        health: Optional[HealthMonitor] = None,
    ) -> None:
        self.exchange_id = exchange_id
        self.symbol = symbol
        self.trade_queue = trade_queue
        self.order_book_queue = order_book_queue
        self.liquidation_queue = liquidation_queue
        self.order_book_limit = order_book_limit
        self.reconnect_delay = reconnect_delay
        self.exchange_options = exchange_options or {}
        self.health = health
        self.exchange: Any = None
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        self.exchange = self._build_exchange()
        LOGGER.info("starting streams exchange=%s symbol=%s", self.exchange_id, self.symbol)
        self._tasks = [
            asyncio.create_task(self._watch_trades(), name="watch-trades"),
            asyncio.create_task(self._watch_order_book(), name="watch-order-book"),
            asyncio.create_task(self._watch_liquidations(), name="watch-liquidations"),
        ]

    async def stop(self) -> None:
        self._stop.set()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self.exchange is not None:
            close = getattr(self.exchange, "close", None)
            if close is not None:
                await close()

    def _build_exchange(self) -> Any:
        return build_ccxt_pro_exchange(self.exchange_id, self.exchange_options)

    async def _watch_loop(
        self,
        stream_name: str,
        watcher: Callable[[], Awaitable[Any]],
        handler: Callable[[Any], Awaitable[None]],
    ) -> None:
        while not self._stop.is_set():
            try:
                payload = await watcher()
                await handler(payload)
            except asyncio.CancelledError:
                raise
            except Exception:
                if self.health is not None:
                    self.health.reconnect(stream_name)
                LOGGER.exception(
                    "stream=%s disconnected or failed; reconnecting in %.1fs",
                    stream_name,
                    self.reconnect_delay,
                )
                await asyncio.sleep(self.reconnect_delay)

    async def _watch_trades(self) -> None:
        async def watcher() -> Any:
            return await self.exchange.watch_trades(self.symbol)

        async def handler(payload: Any) -> None:
            trades = payload if isinstance(payload, list) else [payload]
            now = asyncio.get_running_loop().time()
            for trade in trades:
                tick = self._parse_trade(trade, now)
                if tick is not None:
                    await self._put_latest(self.trade_queue, tick)

        await self._watch_loop("trades", watcher, handler)

    async def _watch_order_book(self) -> None:
        async def watcher() -> Any:
            return await self.exchange.watch_order_book(
                self.symbol,
                limit=self.order_book_limit,
            )

        async def handler(payload: Any) -> None:
            await self._put_latest(self.order_book_queue, payload)

        await self._watch_loop("order_book_l2", watcher, handler)

    async def _watch_liquidations(self) -> None:
        watcher = getattr(self.exchange, "watch_liquidations", None)
        if watcher is None:
            LOGGER.warning(
                "exchange=%s has no watch_liquidations(); liquidation stream is stubbed",
                self.exchange_id,
            )
            await self._liquidation_stub()
            return

        async def call_watcher() -> Any:
            return await watcher(self.symbol)

        async def handler(payload: Any) -> None:
            liquidations = payload if isinstance(payload, list) else [payload]
            now = asyncio.get_running_loop().time()
            for item in liquidations:
                tick = self._parse_liquidation(item, now)
                if tick is not None:
                    await self._put_latest(self.liquidation_queue, tick)

        await self._watch_loop("liquidations", call_watcher, handler)

    async def _liquidation_stub(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(1.0)

    async def _put_latest(self, queue: asyncio.Queue[Any], item: Any) -> None:
        if queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()
                queue.task_done()
        await queue.put(item)

    def _parse_trade(self, trade: dict[str, Any], received_at: float) -> Optional[TradeTick]:
        amount = self._as_float(trade.get("amount"))
        if amount <= 0:
            return None
        side = str(trade.get("side") or "").lower()
        if side not in {"buy", "sell"}:
            return None
        return TradeTick(
            received_at=received_at,
            exchange_ts=self._as_optional_int(trade.get("timestamp")),
            side=side,
            amount=amount,
            price=self._as_optional_float(trade.get("price")),
        )

    def _parse_liquidation(
        self,
        liquidation: dict[str, Any],
        received_at: float,
    ) -> Optional[LiquidationTick]:
        amount = self._as_float(
            liquidation.get("amount")
            or liquidation.get("contracts")
            or liquidation.get("contractSize")
        )
        if amount <= 0:
            return None
        side = self._extract_liquidation_side(liquidation)
        return LiquidationTick(
            received_at=received_at,
            exchange_ts=self._as_optional_int(liquidation.get("timestamp")),
            side=side,
            amount=amount,
            price=self._as_optional_float(liquidation.get("price")),
        )

    def _extract_liquidation_side(self, liquidation: dict[str, Any]) -> str:
        raw_values = [
            liquidation.get("side"),
            liquidation.get("info", {}).get("side")
            if isinstance(liquidation.get("info"), dict)
            else None,
            liquidation.get("info", {}).get("S")
            if isinstance(liquidation.get("info"), dict)
            else None,
        ]
        raw = " ".join(str(value).lower() for value in raw_values if value)
        if "short" in raw:
            return "short"
        if "long" in raw:
            return "long"
        if "buy" in raw:
            return "buy"
        if "sell" in raw:
            return "sell"
        return "unknown"

    def _as_float(self, value: Any) -> float:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return 0.0
        if math.isnan(result) or math.isinf(result):
            return 0.0
        return result

    def _as_optional_int(self, value: Any) -> Optional[int]:
        try:
            result = int(value)
        except (TypeError, ValueError):
            return None
        return result

    def _as_optional_float(self, value: Any) -> Optional[float]:
        result = self._as_float(value)
        return result if result > 0 else None

    def _as_optional_int(self, value: Any) -> Optional[int]:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None


class MarketUniverse:
    """Loads and filters tradable markets for the broad scanner."""

    def __init__(
        self,
        exchange: Any,
        *,
        quote: str = "USDT",
        max_markets: int = 150,
        min_quote_volume: float = 1_000_000.0,
    ) -> None:
        self.exchange = exchange
        self.quote = quote
        self.max_markets = max_markets
        self.min_quote_volume = min_quote_volume

    async def load_symbols(self) -> list[str]:
        markets = await self._load_markets()
        symbols = [
            symbol
            for symbol, market in markets.items()
            if self._is_supported_market(symbol, market)
        ]
        tickers = await self._fetch_tickers(symbols)
        ranked = sorted(
            symbols,
            key=lambda symbol: self._ticker_quote_volume(tickers.get(symbol, {})),
            reverse=True,
        )
        if tickers:
            ranked = [
                symbol
                for symbol in ranked
                if self._ticker_quote_volume(tickers.get(symbol, {})) >= self.min_quote_volume
            ]
        selected = ranked[: self.max_markets]
        LOGGER.info(
            "market universe loaded quote=%s symbols=%d selected=%d min_quote_volume=%.0f",
            self.quote,
            len(symbols),
            len(selected),
            self.min_quote_volume,
        )
        return selected

    async def _load_markets(self) -> dict[str, dict[str, Any]]:
        exchange_id = str(getattr(self.exchange, "id", "")).lower()
        if exchange_id == "bybit":
            markets = await self._load_bybit_linear_markets()
            if markets:
                return markets
        return await self.exchange.load_markets()

    async def _load_bybit_linear_markets(self) -> dict[str, dict[str, Any]]:
        fetch = getattr(self.exchange, "publicGetV5MarketInstrumentsInfo", None)
        if fetch is None:
            return {}
        raw_markets: list[dict[str, Any]] = []
        cursor: Optional[str] = None
        request = {
            "category": "linear",
            "limit": 1000,
        }
        while True:
            params = dict(request)
            if cursor:
                params["cursor"] = cursor
            response = await fetch(params)
            result = response.get("result", {}) if isinstance(response, dict) else {}
            chunk = result.get("list", []) if isinstance(result, dict) else []
            if isinstance(chunk, list):
                raw_markets.extend(item for item in chunk if isinstance(item, dict))
            cursor = result.get("nextPageCursor") if isinstance(result, dict) else None
            if not cursor:
                break

        markets: dict[str, dict[str, Any]] = {}
        for raw_market in raw_markets:
            market = self._parse_bybit_linear_market(raw_market)
            if market is not None:
                markets[market["symbol"]] = market
        self._install_exchange_markets(markets)
        LOGGER.info("loaded bybit linear markets without prelaunch symbols=%d", len(markets))
        return markets

    def _parse_bybit_linear_market(self, raw_market: dict[str, Any]) -> Optional[dict[str, Any]]:
        market_id = str(raw_market.get("symbol") or "")
        base = str(raw_market.get("baseCoin") or "")
        quote = str(raw_market.get("quoteCoin") or "")
        settle = str(raw_market.get("settleCoin") or quote)
        contract_type = str(raw_market.get("contractType") or "")
        if not market_id or not base or quote != self.quote or settle != self.quote:
            return None
        if contract_type not in {"LinearPerpetual", "LinearFutures"}:
            return None
        expiry = self._as_optional_int(raw_market.get("deliveryTime"))
        is_future = contract_type == "LinearFutures" and expiry not in {None, 0}
        symbol = f"{base}/{quote}:{settle}" if not is_future else f"{base}/{quote}:{settle}-{expiry}"
        return {
            "id": market_id,
            "symbol": symbol,
            "base": base,
            "quote": quote,
            "settle": settle,
            "baseId": base,
            "quoteId": quote,
            "settleId": settle,
            "type": "future" if is_future else "swap",
            "spot": False,
            "margin": False,
            "swap": not is_future,
            "future": is_future,
            "option": False,
            "contract": True,
            "linear": True,
            "inverse": False,
            "active": raw_market.get("status") == "Trading",
            "contractSize": 1.0,
            "precision": {
                "amount": self._as_float((raw_market.get("lotSizeFilter") or {}).get("qtyStep")),
                "price": self._as_float((raw_market.get("priceFilter") or {}).get("tickSize")),
            },
            "limits": {
                "amount": {
                    "min": self._as_float((raw_market.get("lotSizeFilter") or {}).get("minOrderQty")),
                    "max": self._as_float((raw_market.get("lotSizeFilter") or {}).get("maxOrderQty")),
                },
                "price": {
                    "min": self._as_float((raw_market.get("priceFilter") or {}).get("minPrice")),
                    "max": self._as_float((raw_market.get("priceFilter") or {}).get("maxPrice")),
                },
                "cost": {"min": 0.0, "max": None},
                "leverage": {
                    "min": self._as_float((raw_market.get("leverageFilter") or {}).get("minLeverage")),
                    "max": self._as_float((raw_market.get("leverageFilter") or {}).get("maxLeverage")),
                },
            },
            "info": raw_market,
        }

    def _install_exchange_markets(self, markets: dict[str, dict[str, Any]]) -> None:
        if not markets:
            return
        set_markets = getattr(self.exchange, "set_markets", None)
        if set_markets is not None:
            set_markets(list(markets.values()))
            return
        self.exchange.markets = markets
        self.exchange.symbols = list(markets)
        self.exchange.markets_by_id = {
            str(market["id"]): market for market in markets.values()
        }

    async def _fetch_tickers(self, symbols: list[str]) -> dict[str, dict[str, Any]]:
        fetch_tickers = getattr(self.exchange, "fetch_tickers", None)
        if fetch_tickers is None:
            return {}
        try:
            return await fetch_tickers(symbols)
        except Exception:
            LOGGER.exception("could not fetch tickers for universe ranking; using market order")
            return {}

    def _is_supported_market(self, symbol: str, market: dict[str, Any]) -> bool:
        if not market.get("active", True):
            return False
        if market.get("quote") != self.quote:
            return False
        if market.get("spot"):
            return False
        return bool(market.get("swap") or market.get("future") or market.get("contract"))

    def _ticker_quote_volume(self, ticker: dict[str, Any]) -> float:
        info = ticker.get("info")
        info_turnover = info.get("turnover24h") if isinstance(info, dict) else None
        return self._as_float(
            ticker.get("quoteVolume")
            or info_turnover
            or ticker.get("baseVolume")
        )

    def _as_float(self, value: Any) -> float:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return 0.0
        if math.isnan(result) or math.isinf(result):
            return 0.0
        return result

    def _as_optional_int(self, value: Any) -> Optional[int]:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None


class CandidateState:
    """Rolling ticker state for one symbol in the broad scanner."""

    def __init__(self, symbol: str, *, window_seconds: float, short_window_seconds: float) -> None:
        self.symbol = symbol
        self.window_seconds = window_seconds
        self.short_window_seconds = short_window_seconds
        self.samples: Deque[TickerSample] = deque()

    def update(self, sample: TickerSample) -> None:
        self.samples.append(sample)
        self._purge(sample.received_at)

    def score(self, now: float, *, max_spread_bps: float) -> Optional[CandidateSnapshot]:
        self._purge(now)
        if len(self.samples) < 3:
            return None
        latest = self.samples[-1]
        if latest.last is None or latest.last <= 0:
            return None

        older_short = self._sample_before(now - self.short_window_seconds)
        older_full = self.samples[0]
        if older_short is None or older_short.last is None or older_full.last is None:
            return None

        recent_rate = self._quote_volume_rate(older_short, latest)
        baseline_rate = self._quote_volume_rate(older_full, latest)
        relative_volume_acceleration = recent_rate / baseline_rate if baseline_rate > 0 else 0.0
        tape_speed_zscore = (
            (recent_rate - baseline_rate) / baseline_rate if baseline_rate > 0 else 0.0
        )
        short_return = latest.last / older_short.last - 1.0
        direction = "pump" if short_return >= 0 else "dump"
        spread_bps = self._spread_bps(latest)
        spread_quality = max(0.0, min(1.0, 1.0 - spread_bps / max_spread_bps))
        if latest.bid is None or latest.ask is None or latest.ask <= latest.bid:
            raw_book_pressure = 0.5
        else:
            raw_book_pressure = self._ticker_pressure(latest)
        book_pressure = raw_book_pressure if direction == "pump" else 1.0 - raw_book_pressure

        normalized_volume = max(0.0, min(1.0, relative_volume_acceleration / 5.0))
        normalized_tape = max(0.0, min(1.0, tape_speed_zscore / 4.0))
        normalized_return = max(0.0, min(1.0, abs(short_return) / 0.01))
        score = (
            0.30 * normalized_volume
            + 0.20 * normalized_tape
            + 0.20 * normalized_return
            + 0.15 * spread_quality
            + 0.15 * book_pressure
        )
        if abs(short_return) > 0.03:
            score *= 0.35
        if spread_bps > max_spread_bps:
            score *= 0.25
        if latest.quote_volume is None and latest.base_volume is None:
            score *= 0.50

        return CandidateSnapshot(
            symbol=self.symbol,
            direction=direction,
            score=score,
            relative_volume_acceleration=relative_volume_acceleration,
            tape_speed_zscore=tape_speed_zscore,
            short_return=short_return,
            spread_quality=spread_quality,
            book_pressure=book_pressure,
            quote_volume=latest.quote_volume or 0.0,
            spread_bps=spread_bps,
        )

    def _purge(self, now: float) -> None:
        cutoff = now - self.window_seconds
        while self.samples and self.samples[0].received_at < cutoff:
            self.samples.popleft()

    def _sample_before(self, cutoff: float) -> Optional[TickerSample]:
        candidate = None
        for sample in self.samples:
            if sample.received_at <= cutoff:
                candidate = sample
            else:
                break
        return candidate or (self.samples[0] if self.samples else None)

    def _quote_volume_rate(self, old: TickerSample, new: TickerSample) -> float:
        old_volume = old.quote_volume if old.quote_volume is not None else old.base_volume
        new_volume = new.quote_volume if new.quote_volume is not None else new.base_volume
        if old_volume is None or new_volume is None:
            return 0.0
        elapsed = max(new.received_at - old.received_at, 1e-9)
        delta = max(new_volume - old_volume, 0.0)
        return delta / elapsed

    def _spread_bps(self, sample: TickerSample) -> float:
        if sample.bid is None or sample.ask is None or sample.bid <= 0 or sample.ask <= 0:
            return 10_000.0
        mid = (sample.bid + sample.ask) / 2.0
        if mid <= 0:
            return 10_000.0
        return (sample.ask - sample.bid) / mid * 10_000.0

    def _ticker_pressure(self, sample: TickerSample) -> float:
        if (
            sample.last is None
            or sample.bid is None
            or sample.ask is None
            or sample.ask <= sample.bid
        ):
            return 0.0
        pressure = (sample.last - sample.bid) / (sample.ask - sample.bid)
        return max(0.0, min(1.0, pressure))


class BroadMarketScanner:
    """Cheap first-pass scanner that ranks many symbols before deep streaming."""

    def __init__(
        self,
        *,
        exchange_id: str,
        quote: str = "USDT",
        max_markets: int = 150,
        min_quote_volume: float = 1_000_000.0,
        hotlist_size: int = 15,
        scanner_window_seconds: float = 60.0,
        scanner_short_window_seconds: float = 10.0,
        max_spread_bps: float = 15.0,
        min_candidate_score: float = 0.45,
        reconnect_delay: float = 2.0,
        exchange_options: Optional[dict[str, Any]] = None,
        health: Optional[HealthMonitor] = None,
    ) -> None:
        self.exchange_id = exchange_id
        self.quote = quote
        self.max_markets = max_markets
        self.min_quote_volume = min_quote_volume
        self.hotlist_size = hotlist_size
        self.scanner_window_seconds = scanner_window_seconds
        self.scanner_short_window_seconds = scanner_short_window_seconds
        self.max_spread_bps = max_spread_bps
        self.min_candidate_score = min_candidate_score
        self.reconnect_delay = reconnect_delay
        self.exchange_options = exchange_options or {}
        self.health = health
        self.exchange: Any = None
        self.symbols: list[str] = []
        self.states: dict[str, CandidateState] = {}
        self._latest_candidates: list[CandidateSnapshot] = []
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[None]] = []
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        self.exchange = build_ccxt_pro_exchange(self.exchange_id, self.exchange_options)
        try:
            self.symbols = await MarketUniverse(
                self.exchange,
                quote=self.quote,
                max_markets=self.max_markets,
                min_quote_volume=self.min_quote_volume,
            ).load_symbols()
            self.states = {
                symbol: CandidateState(
                    symbol,
                    window_seconds=self.scanner_window_seconds,
                    short_window_seconds=self.scanner_short_window_seconds,
                )
                for symbol in self.symbols
            }
            if not self.symbols:
                raise RuntimeError("market universe is empty; scanner has nothing to watch")
            self._tasks = [asyncio.create_task(self._watch_tickers(), name="broad-watch-tickers")]
        except Exception:
            await self.stop()
            raise

    async def stop(self) -> None:
        self._stop.set()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        if self.exchange is not None:
            close = getattr(self.exchange, "close", None)
            if close is not None:
                await close()

    async def top_candidates(self) -> list[CandidateSnapshot]:
        async with self._lock:
            return list(self._latest_candidates)

    async def _watch_tickers(self) -> None:
        has_watch_tickers = bool(getattr(self.exchange, "has", {}).get("watchTickers"))
        if has_watch_tickers:
            await self._watch_all_tickers()
            return
        LOGGER.warning(
            "exchange=%s does not advertise watchTickers; falling back to watch_ticker tasks",
            self.exchange_id,
        )
        self._tasks.extend(
            asyncio.create_task(self._watch_single_ticker(symbol), name=f"watch-ticker-{symbol}")
            for symbol in self.symbols
        )
        while not self._stop.is_set():
            await asyncio.sleep(1.0)

    async def _watch_all_tickers(self) -> None:
        while not self._stop.is_set():
            try:
                tickers = await self.exchange.watch_tickers(self.symbols)
                await self._handle_tickers(tickers)
            except asyncio.CancelledError:
                raise
            except Exception:
                if self.health is not None:
                    self.health.reconnect("watch_tickers")
                LOGGER.exception(
                    "broad ticker stream failed; reconnecting in %.1fs",
                    self.reconnect_delay,
                )
                await asyncio.sleep(self.reconnect_delay)

    async def _watch_single_ticker(self, symbol: str) -> None:
        while not self._stop.is_set():
            try:
                ticker = await self.exchange.watch_ticker(symbol)
                await self._handle_tickers({symbol: ticker})
            except asyncio.CancelledError:
                raise
            except Exception:
                if self.health is not None:
                    self.health.reconnect(f"watch_ticker:{symbol}")
                LOGGER.exception(
                    "ticker stream failed symbol=%s; reconnecting in %.1fs",
                    symbol,
                    self.reconnect_delay,
                )
                await asyncio.sleep(self.reconnect_delay)

    async def _handle_tickers(self, tickers: dict[str, dict[str, Any]]) -> None:
        now = asyncio.get_running_loop().time()
        for symbol, ticker in tickers.items():
            state = self.states.get(symbol)
            if state is None:
                continue
            sample = self._parse_ticker(ticker, now)
            if sample is not None:
                state.update(sample)
        candidates = self._rank_candidates(now)
        async with self._lock:
            self._latest_candidates = candidates

    def _rank_candidates(self, now: float) -> list[CandidateSnapshot]:
        candidates = []
        for state in self.states.values():
            snapshot = state.score(now, max_spread_bps=self.max_spread_bps)
            if snapshot is not None and snapshot.score >= self.min_candidate_score:
                candidates.append(snapshot)
        candidates.sort(key=lambda candidate: candidate.score, reverse=True)
        return candidates[: self.hotlist_size]

    def _parse_ticker(self, ticker: dict[str, Any], now: float) -> Optional[TickerSample]:
        symbol = ticker.get("symbol")
        if not symbol:
            return None
        last = self._as_optional_float(ticker.get("last") or ticker.get("close"))
        bid = self._as_optional_float(ticker.get("bid"))
        ask = self._as_optional_float(ticker.get("ask"))
        base_volume = self._as_optional_float(ticker.get("baseVolume"))
        info = ticker.get("info")
        info_turnover = info.get("turnover24h") if isinstance(info, dict) else None
        quote_volume = self._as_optional_float(
            ticker.get("quoteVolume")
            or info_turnover
        )
        return TickerSample(
            received_at=now,
            last=last,
            bid=bid,
            ask=ask,
            base_volume=base_volume,
            quote_volume=quote_volume,
        )

    def _as_optional_float(self, value: Any) -> Optional[float]:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return None
        if result <= 0 or math.isnan(result) or math.isinf(result):
            return None
        return result


class MetricsCalculator:
    """Calculates rolling microstructure metrics from live stream events."""

    def __init__(
        self,
        *,
        fast_window_seconds: float = 3.0,
        cvd_exit_window_seconds: float = 1.0,
        baseline_seconds: float = 300.0,
        baseline_sample_interval: float = 1.0,
        liquidation_spike_multiplier: float = 5.0,
    ) -> None:
        self.fast_window_seconds = fast_window_seconds
        self.cvd_exit_window_seconds = cvd_exit_window_seconds
        self.baseline_seconds = baseline_seconds
        self.baseline_sample_interval = baseline_sample_interval
        self.liquidation_spike_multiplier = liquidation_spike_multiplier
        self.trades: Deque[TradeTick] = deque()
        self.liquidations: Deque[LiquidationTick] = deque()
        self.baseline_speed_samples: Deque[tuple[float, float]] = deque()
        self.baseline_obi_samples: Deque[tuple[float, float]] = deque()
        self.baseline_short_liq_samples: Deque[tuple[float, float]] = deque()
        self.baseline_long_liq_samples: Deque[tuple[float, float]] = deque()
        self.last_order_book: Optional[dict[str, Any]] = None
        self.started_at = monotonic_now()
        self.last_trade_at: Optional[float] = None
        self.last_order_book_at: Optional[float] = None
        self.last_liquidation_at: Optional[float] = None
        self._last_baseline_sample_at = 0.0

    def on_trade(self, trade: TradeTick) -> MetricsSnapshot:
        self.trades.append(trade)
        self.last_trade_at = trade.received_at
        self._purge(trade.received_at)
        return self.snapshot(trade.received_at)

    def on_order_book(
        self,
        order_book: dict[str, Any],
        now: Optional[float] = None,
    ) -> MetricsSnapshot:
        self.last_order_book = order_book
        now = now if now is not None else monotonic_now()
        self.last_order_book_at = now
        self._purge(now)
        return self.snapshot(now)

    def on_liquidation(self, liquidation: LiquidationTick) -> MetricsSnapshot:
        self.liquidations.append(liquidation)
        self.last_liquidation_at = liquidation.received_at
        self._purge(liquidation.received_at)
        return self.snapshot(liquidation.received_at)

    def sample_baseline(self) -> MetricsSnapshot:
        now = monotonic_now()
        return self.sample_baseline_at(now)

    def sample_baseline_at(self, now: float) -> MetricsSnapshot:
        self._purge(now)
        snapshot = self.snapshot(now)
        if now - self._last_baseline_sample_at >= self.baseline_sample_interval:
            self.baseline_speed_samples.append((now, snapshot.speed_3s))
            self.baseline_obi_samples.append((now, snapshot.obi_top5))
            self.baseline_short_liq_samples.append((now, snapshot.liquidation_short_volume_3s))
            self.baseline_long_liq_samples.append((now, snapshot.liquidation_long_volume_3s))
            self._last_baseline_sample_at = now
            self._purge_baseline(now)
        return snapshot

    def snapshot(self, now: Optional[float] = None) -> MetricsSnapshot:
        now = now if now is not None else monotonic_now()
        self._purge(now)
        speed_3s = sum(trade.amount for trade in self.trades)
        buy_volume = sum(trade.amount for trade in self.trades if trade.side == "buy")
        sell_volume = sum(trade.amount for trade in self.trades if trade.side == "sell")
        cvd_3s = buy_volume - sell_volume
        cvd_1s = self._cvd_since(now - self.cvd_exit_window_seconds)
        obi_top5 = self._calculate_obi_top5()
        short_liq_3s = sum(
            item.amount for item in self.liquidations if self._is_short_liquidation(item)
        )
        long_liq_3s = sum(
            item.amount for item in self.liquidations if self._is_long_liquidation(item)
        )
        median_speed = self._median_from_samples(self.baseline_speed_samples)
        median_obi = self._median_from_samples(self.baseline_obi_samples)
        short_liquidation_spike = self._has_liquidation_spike(
            short_liq_3s,
            self.baseline_short_liq_samples,
        )
        long_liquidation_spike = self._has_liquidation_spike(
            long_liq_3s,
            self.baseline_long_liq_samples,
        )
        liquidation_spike = short_liquidation_spike or long_liquidation_spike
        return MetricsSnapshot(
            now=now,
            speed_3s=speed_3s,
            cvd_3s=cvd_3s,
            cvd_1s=cvd_1s,
            tape_volume_3s=speed_3s,
            obi_top5=obi_top5,
            liquidation_spike=liquidation_spike,
            liquidation_short_spike=short_liquidation_spike,
            liquidation_long_spike=long_liquidation_spike,
            liquidation_short_volume_3s=short_liq_3s,
            liquidation_long_volume_3s=long_liq_3s,
            median_speed=median_speed,
            median_obi=median_obi,
            baseline_ready=self.baseline_ready(now),
            trade_age_seconds=self._age(now, self.last_trade_at),
            order_book_age_seconds=self._age(now, self.last_order_book_at),
            liquidation_age_seconds=self._age(now, self.last_liquidation_at),
        )

    def baseline_ready(self, now: Optional[float] = None) -> bool:
        now = now if now is not None else monotonic_now()
        return (
            now - self.started_at >= self.baseline_seconds
            and len(self.baseline_speed_samples) >= 30
            and len(self.baseline_obi_samples) >= 30
        )

    def _purge(self, now: float) -> None:
        fast_cutoff = now - self.fast_window_seconds
        while self.trades and self.trades[0].received_at < fast_cutoff:
            self.trades.popleft()
        while self.liquidations and self.liquidations[0].received_at < fast_cutoff:
            self.liquidations.popleft()
        self._purge_baseline(now)

    def _purge_baseline(self, now: float) -> None:
        cutoff = now - self.baseline_seconds
        while self.baseline_speed_samples and self.baseline_speed_samples[0][0] < cutoff:
            self.baseline_speed_samples.popleft()
        while self.baseline_obi_samples and self.baseline_obi_samples[0][0] < cutoff:
            self.baseline_obi_samples.popleft()
        while (
            self.baseline_short_liq_samples
            and self.baseline_short_liq_samples[0][0] < cutoff
        ):
            self.baseline_short_liq_samples.popleft()
        while (
            self.baseline_long_liq_samples
            and self.baseline_long_liq_samples[0][0] < cutoff
        ):
            self.baseline_long_liq_samples.popleft()

    def _cvd_since(self, cutoff: float) -> float:
        buy_volume = 0.0
        sell_volume = 0.0
        for trade in self.trades:
            if trade.received_at < cutoff:
                continue
            if trade.side == "buy":
                buy_volume += trade.amount
            elif trade.side == "sell":
                sell_volume += trade.amount
        return buy_volume - sell_volume

    def _calculate_obi_top5(self) -> float:
        if not self.last_order_book:
            return 0.0
        bids = self.last_order_book.get("bids") or []
        asks = self.last_order_book.get("asks") or []
        bid_volume = self._sum_book_amounts(bids[:5])
        ask_volume = self._sum_book_amounts(asks[:5])
        denominator = bid_volume + ask_volume
        if denominator <= 0:
            return 0.0
        return (bid_volume - ask_volume) / denominator

    def _sum_book_amounts(self, levels: list[Any]) -> float:
        total = 0.0
        for level in levels:
            if isinstance(level, (list, tuple)) and len(level) >= 2:
                total += self._as_float(level[1])
        return total

    def _has_liquidation_spike(
        self,
        liquidation_volume_3s: float,
        baseline_samples: Deque[tuple[float, float]],
    ) -> bool:
        if liquidation_volume_3s <= 0:
            return False
        historic_values = [value for _, value in baseline_samples]
        if not historic_values:
            return False
        median_liq = statistics.median(historic_values)
        if median_liq <= 0:
            return self.baseline_ready() and liquidation_volume_3s > 0
        return liquidation_volume_3s >= median_liq * self.liquidation_spike_multiplier

    def _is_short_liquidation(self, liquidation: LiquidationTick) -> bool:
        return liquidation.side in {"short", "buy"}

    def _is_long_liquidation(self, liquidation: LiquidationTick) -> bool:
        return liquidation.side in {"long", "sell"}

    def _median_from_samples(self, samples: Deque[tuple[float, float]]) -> Optional[float]:
        values = [value for _, value in samples]
        if not values:
            return None
        return statistics.median(values)

    def _age(self, now: float, timestamp: Optional[float]) -> Optional[float]:
        if timestamp is None:
            return None
        return max(0.0, now - timestamp)

    def _as_float(self, value: Any) -> float:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return 0.0
        if math.isnan(result) or math.isinf(result):
            return 0.0
        return result


class RiskManager:
    """Shared position and cooldown limits across all scanned symbols."""

    def __init__(
        self,
        *,
        max_open_positions: int = 1,
        symbol_cooldown_seconds: float = 60.0,
    ) -> None:
        self.max_open_positions = max_open_positions
        self.symbol_cooldown_seconds = symbol_cooldown_seconds
        self.open_symbols: set[str] = set()
        self.cooldowns: dict[str, float] = {}
        self._lock = asyncio.Lock()

    async def can_enter(self, symbol: str, now: float) -> bool:
        async with self._lock:
            if symbol in self.open_symbols:
                return False
            if len(self.open_symbols) >= self.max_open_positions:
                return False
            cooldown_until = self.cooldowns.get(symbol, 0.0)
            return now >= cooldown_until

    async def on_entry(self, symbol: str) -> None:
        async with self._lock:
            self.open_symbols.add(symbol)

    async def on_exit(self, symbol: str, now: float) -> None:
        async with self._lock:
            self.open_symbols.discard(symbol)
            self.cooldowns[symbol] = now + self.symbol_cooldown_seconds

    async def export_state(self) -> dict[str, Any]:
        async with self._lock:
            return {
                "open_symbols": sorted(self.open_symbols),
                "cooldowns": dict(self.cooldowns),
            }

    async def import_state(self, state: dict[str, Any]) -> None:
        async with self._lock:
            open_symbols = state.get("open_symbols", [])
            cooldowns = state.get("cooldowns", {})
            self.open_symbols = set(open_symbols) if isinstance(open_symbols, list) else set()
            if isinstance(cooldowns, dict):
                self.cooldowns = {
                    str(symbol): float(until)
                    for symbol, until in cooldowns.items()
                }
            else:
                self.cooldowns = {}


class ExecutionEngine:
    """Signal evaluation and mock order execution."""

    def __init__(
        self,
        symbol: str,
        *,
        order_amount: float,
        time_stop_seconds: float = 10.0,
        speed_multiplier: float = 5.0,
        cvd_volume_ratio: float = 0.70,
        min_obi: float = 0.30,
        exit_speed_fraction: float = 0.40,
        mock_trading: bool = True,
        risk_manager: Optional[RiskManager] = None,
        entry_enabled: bool = True,
        entry_direction: str = "pump",
        require_liquidation_spike: bool = False,
        max_entry_slippage_bps: float = 25.0,
        market_rules: Optional[MarketRules] = None,
        execution_costs: Optional[ExecutionCosts] = None,
        max_stream_staleness_seconds: float = 5.0,
        max_order_latency_ms: float = 250.0,
        min_ioc_fill_fraction: float = 0.95,
        liquidation_confidence_boost: float = 0.85,
        exchange_options: Optional[dict[str, Any]] = None,
        health: Optional[HealthMonitor] = None,
        paper_account: Optional[PaperAccount] = None,
        event_journal: Optional[EventJournal] = None,
    ) -> None:
        self.symbol = symbol
        self.order_amount = order_amount
        self.time_stop_seconds = time_stop_seconds
        self.speed_multiplier = speed_multiplier
        self.cvd_volume_ratio = cvd_volume_ratio
        self.min_obi = min_obi
        self.exit_speed_fraction = exit_speed_fraction
        self.mock_trading = mock_trading
        self.risk_manager = risk_manager
        self.entry_enabled = entry_enabled
        self.entry_direction = entry_direction
        self.require_liquidation_spike = require_liquidation_spike
        self.max_entry_slippage_bps = max_entry_slippage_bps
        self.market_rules = market_rules or MarketRules()
        self.execution_costs = execution_costs or ExecutionCosts()
        self.max_stream_staleness_seconds = max_stream_staleness_seconds
        self.max_order_latency_ms = max_order_latency_ms
        self.min_ioc_fill_fraction = min_ioc_fill_fraction
        self.liquidation_confidence_boost = max(0.1, min(1.0, liquidation_confidence_boost))
        self.health = health
        self.paper_account = paper_account
        self.event_journal = event_journal
        self.position: Optional[Position] = None
        self.trade_history: list[TradeRecord] = []
        self.realized_pnl: float = 0.0
        self._lock = asyncio.Lock()

    async def set_entry_gate(self, *, enabled: bool, direction: str) -> None:
        async with self._lock:
            self.entry_enabled = enabled
            self.entry_direction = direction

    async def export_state(self) -> dict[str, Any]:
        async with self._lock:
            return {
                "position": asdict(self.position) if self.position is not None else None,
                "trade_history": [asdict(trade) for trade in self.trade_history[-500:]],
                "realized_pnl": self.realized_pnl,
                "entry_enabled": self.entry_enabled,
                "entry_direction": self.entry_direction,
            }

    async def import_state(self, state: dict[str, Any]) -> None:
        async with self._lock:
            position = state.get("position")
            if isinstance(position, dict):
                self.position = Position(
                    side=str(position.get("side", "long")),
                    amount=float(position.get("amount", 0.0)),
                    entry_time=float(position.get("entry_time", monotonic_now())),
                    entry_speed=float(position.get("entry_speed", 0.0)),
                    entry_price=self._optional_float(position.get("entry_price")),
                    entry_fee=float(position.get("entry_fee", 0.0)),
                    entry_order_id=position.get("entry_order_id"),
                )
            self.realized_pnl = float(state.get("realized_pnl", 0.0))
            history = state.get("trade_history", [])
            if isinstance(history, list):
                self.trade_history = [
                    self._trade_record_from_dict(item)
                    for item in history
                    if isinstance(item, dict)
                ]

    async def on_metrics(
        self,
        snapshot: MetricsSnapshot,
        *,
        last_price: Optional[float],
        order_book: Optional[dict[str, Any]],
    ) -> None:
        async with self._lock:
            if self.position is None:
                await self._maybe_enter(snapshot, last_price, order_book)
            else:
                await self._maybe_exit(snapshot, last_price, order_book)

    async def _maybe_enter(
        self,
        snapshot: MetricsSnapshot,
        last_price: Optional[float],
        order_book: Optional[dict[str, Any]],
    ) -> None:
        if not self.entry_enabled:
            return
        if not snapshot.baseline_ready:
            return
        stale_reason = self._stale_reason(snapshot)
        if stale_reason is not None:
            self._block(stale_reason)
            return
        if snapshot.median_speed is None or snapshot.median_speed <= 0:
            return
        cvd_ratio = snapshot.cvd_3s / snapshot.tape_volume_3s if snapshot.tape_volume_3s > 0 else 0.0
        direction = self.entry_direction
        is_dump = direction == "dump"
        if is_dump:
            liquidation_trigger = snapshot.liquidation_long_spike
            position_side = "short"
            order_side = "sell"
        else:
            liquidation_trigger = snapshot.liquidation_short_spike
            position_side = "long"
            order_side = "buy"
        confidence_multiplier = (
            self.liquidation_confidence_boost if liquidation_trigger else 1.0
        )
        speed_trigger = (
            snapshot.speed_3s
            >= snapshot.median_speed * self.speed_multiplier * confidence_multiplier
        )
        required_cvd_ratio = self.cvd_volume_ratio * confidence_multiplier
        required_obi = self.min_obi * confidence_multiplier
        if is_dump:
            cvd_trigger = snapshot.cvd_3s < 0 and abs(cvd_ratio) > required_cvd_ratio
            obi_trigger = snapshot.obi_top5 < -required_obi
        else:
            cvd_trigger = snapshot.cvd_3s > 0 and cvd_ratio > required_cvd_ratio
            obi_trigger = snapshot.obi_top5 > required_obi
        if not (speed_trigger and cvd_trigger and obi_trigger):
            return
        if self.require_liquidation_spike and not liquidation_trigger:
            self._block("missing_liquidation_spike")
            return
        estimated_slippage_bps = self._estimate_market_slippage_bps(
            order_book,
            side=order_side,
            amount=self.order_amount,
        )
        if estimated_slippage_bps is None:
            self._block("missing_order_book")
            LOGGER.info("entry blocked by missing order book symbol=%s", self.symbol)
            return
        if estimated_slippage_bps > self.max_entry_slippage_bps:
            self._block("slippage")
            LOGGER.info(
                "entry blocked by slippage symbol=%s side=%s estimated_slippage=%.2fbps max=%.2fbps",
                self.symbol,
                order_side,
                estimated_slippage_bps,
                self.max_entry_slippage_bps,
            )
            return
        requested_amount = self.market_rules.normalize_amount(self.order_amount)
        validation_reason = self.market_rules.validate_order(
            amount=requested_amount,
            price=last_price,
        )
        if validation_reason is not None:
            self._block(validation_reason)
            LOGGER.info(
                "entry blocked by market rules symbol=%s reason=%s amount=%.8f ref_price=%s",
                self.symbol,
                validation_reason,
                requested_amount,
                f"{last_price:.8f}" if last_price is not None else "n/a",
            )
            return
        if self.risk_manager is not None and not await self.risk_manager.can_enter(
            self.symbol,
            snapshot.now,
        ):
            self._block("risk_manager")
            LOGGER.info("entry blocked by risk manager symbol=%s", self.symbol)
            return

        LOGGER.warning(
            "ENTRY TRIGGER symbol=%s side=%s direction=%s speed=%.6f median=%.6f cvd=%.6f cvd_ratio=%.2f obi=%.3f slippage=%.2fbps liq_short_spike=%s liq_long_spike=%s",
            self.symbol,
            position_side,
            direction,
            snapshot.speed_3s,
            snapshot.median_speed,
            snapshot.cvd_3s,
            cvd_ratio,
            snapshot.obi_top5,
            estimated_slippage_bps,
            snapshot.liquidation_short_spike,
            snapshot.liquidation_long_spike,
        )
        order_result = await self._send_order(
            order_side,
            requested_amount,
            "market_or_ioc",
            last_price,
            order_book=order_book,
        )
        if order_result.status != "filled":
            self._block(f"entry_order_{order_result.status}")
            LOGGER.info(
                "entry order not filled symbol=%s status=%s reason=%s filled=%.8f requested=%.8f",
                self.symbol,
                order_result.status,
                order_result.reason,
                order_result.filled_amount,
                order_result.requested_amount,
            )
            return
        if self.risk_manager is not None:
            await self.risk_manager.on_entry(self.symbol)
        if self.paper_account is not None:
            self.paper_account.record_entry(order_result.fee)
        self.position = Position(
            side=position_side,
            amount=order_result.filled_amount,
            entry_time=snapshot.now,
            entry_speed=snapshot.speed_3s,
            entry_price=order_result.average_price,
            entry_fee=order_result.fee,
            entry_order_id=order_result.order_id,
        )
        if self.health is not None:
            self.health.increment("entries")
        if self.event_journal is not None:
            self.event_journal.write(
                "entry",
                symbol=self.symbol,
                position=asdict(self.position),
                order=asdict(order_result),
                direction=direction,
                speed_3s=snapshot.speed_3s,
                cvd_3s=snapshot.cvd_3s,
                obi_top5=snapshot.obi_top5,
            )

    async def _maybe_exit(
        self,
        snapshot: MetricsSnapshot,
        last_price: Optional[float],
        order_book: Optional[dict[str, Any]],
    ) -> None:
        if self.position is None:
            return
        held_seconds = snapshot.now - self.position.entry_time
        speed_exit = snapshot.speed_3s < self.position.entry_speed * self.exit_speed_fraction
        if self.position.side == "short":
            cvd_exit = snapshot.cvd_1s > 0
            exit_order_side = "buy"
            cvd_exit_reason = "cvd_1s_positive"
        else:
            cvd_exit = snapshot.cvd_1s < 0
            exit_order_side = "sell"
            cvd_exit_reason = "cvd_1s_negative"
        time_exit = held_seconds >= self.time_stop_seconds
        if not (speed_exit or cvd_exit or time_exit):
            return

        reasons = []
        if speed_exit:
            reasons.append("speed_faded")
        if cvd_exit:
            reasons.append(cvd_exit_reason)
        if time_exit:
            reasons.append("time_stop")

        LOGGER.warning(
            "EXIT TRIGGER symbol=%s side=%s reasons=%s held=%.2fs speed=%.6f entry_speed=%.6f cvd_1s=%.6f",
            self.symbol,
            self.position.side,
            ",".join(reasons),
            held_seconds,
            snapshot.speed_3s,
            self.position.entry_speed,
            snapshot.cvd_1s,
        )
        position = self.position
        order_result = await self._send_order(
            exit_order_side,
            position.amount,
            "market",
            last_price,
            order_book=order_book,
        )
        if order_result.status not in {"filled", "partial"} or order_result.filled_amount <= 0:
            LOGGER.warning(
                "exit order failed symbol=%s status=%s reason=%s; keeping position open",
                self.symbol,
                order_result.status,
                order_result.reason,
            )
            return
        if order_result.filled_amount < position.amount:
            position.amount -= order_result.filled_amount
            LOGGER.warning(
                "partial exit symbol=%s remaining=%.8f filled=%.8f",
                self.symbol,
                position.amount,
                order_result.filled_amount,
            )
            return
        trade_record = self._build_trade_record(
            position,
            order_result,
            exit_time=snapshot.now,
            reason=",".join(reasons),
        )
        self.trade_history.append(trade_record)
        self.realized_pnl += trade_record.net_pnl
        if self.paper_account is not None:
            self.paper_account.record_exit(trade_record, entry_fee=position.entry_fee)
        LOGGER.warning(
            "TRADE CLOSED symbol=%s side=%s gross_pnl=%.8f fees=%.8f funding=%.8f net_pnl=%.8f realized_pnl=%.8f",
            self.symbol,
            trade_record.side,
            trade_record.gross_pnl,
            trade_record.fees,
            trade_record.funding,
            trade_record.net_pnl,
            self.realized_pnl,
        )
        if self.risk_manager is not None:
            await self.risk_manager.on_exit(self.symbol, snapshot.now)
        self.position = None
        if self.health is not None:
            self.health.increment("exits")
        if self.event_journal is not None:
            self.event_journal.write(
                "exit",
                symbol=self.symbol,
                trade=asdict(trade_record),
                order=asdict(order_result),
                account=self.paper_account.export_state() if self.paper_account is not None else None,
            )

    def _estimate_market_slippage_bps(
        self,
        order_book: Optional[dict[str, Any]],
        *,
        side: str,
        amount: float,
    ) -> Optional[float]:
        if not order_book:
            return None
        levels = order_book.get("asks") if side == "buy" else order_book.get("bids")
        if not levels:
            return None

        remaining = amount
        notional = 0.0
        top_price: Optional[float] = None
        for level in levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                continue
            price = self._as_positive_float(level[0])
            available = self._as_positive_float(level[1])
            if price is None or available is None:
                continue
            if top_price is None:
                top_price = price
            take = min(remaining, available)
            notional += take * price
            remaining -= take
            if remaining <= 1e-12:
                break

        if top_price is None or remaining > 1e-12 or amount <= 0:
            return math.inf
        average_fill = notional / amount
        if side == "buy":
            return max(0.0, (average_fill - top_price) / top_price * 10_000.0)
        return max(0.0, (top_price - average_fill) / top_price * 10_000.0)

    def _as_positive_float(self, value: Any) -> Optional[float]:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return None
        if result <= 0 or math.isnan(result) or math.isinf(result):
            return None
        return result

    def _optional_float(self, value: Any) -> Optional[float]:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return None
        if math.isnan(result) or math.isinf(result):
            return None
        return result

    def _trade_record_from_dict(self, item: dict[str, Any]) -> TradeRecord:
        return TradeRecord(
            symbol=str(item.get("symbol", self.symbol)),
            side=str(item.get("side", "long")),
            amount=float(item.get("amount", 0.0)),
            entry_time=float(item.get("entry_time", 0.0)),
            exit_time=float(item.get("exit_time", 0.0)),
            entry_price=self._optional_float(item.get("entry_price")),
            exit_price=self._optional_float(item.get("exit_price")),
            gross_pnl=float(item.get("gross_pnl", 0.0)),
            fees=float(item.get("fees", 0.0)),
            funding=float(item.get("funding", 0.0)),
            net_pnl=float(item.get("net_pnl", 0.0)),
            reason=str(item.get("reason", "")),
        )

    def _stale_reason(self, snapshot: MetricsSnapshot) -> Optional[str]:
        if snapshot.trade_age_seconds is None:
            return "missing_trade_stream"
        if snapshot.order_book_age_seconds is None:
            return "missing_order_book_stream"
        if snapshot.trade_age_seconds > self.max_stream_staleness_seconds:
            return "stale_trade_stream"
        if snapshot.order_book_age_seconds > self.max_stream_staleness_seconds:
            return "stale_order_book_stream"
        return None

    def _block(self, reason: str) -> None:
        if self.health is not None:
            self.health.block(reason)

    def _build_trade_record(
        self,
        position: Position,
        exit_order: OrderResult,
        *,
        exit_time: float,
        reason: str,
    ) -> TradeRecord:
        entry_price = position.entry_price
        exit_price = exit_order.average_price
        if entry_price is None or exit_price is None:
            gross_pnl = 0.0
        elif position.side == "long":
            gross_pnl = (exit_price - entry_price) * exit_order.filled_amount
        else:
            gross_pnl = (entry_price - exit_price) * exit_order.filled_amount
        held_seconds = exit_time - position.entry_time
        funding = self.execution_costs.funding(
            amount=exit_order.filled_amount,
            price=exit_price,
            held_seconds=held_seconds,
            side=position.side,
        )
        fees = position.entry_fee + exit_order.fee
        net_pnl = gross_pnl - fees - funding
        return TradeRecord(
            symbol=self.symbol,
            side=position.side,
            amount=exit_order.filled_amount,
            entry_time=position.entry_time,
            exit_time=exit_time,
            entry_price=entry_price,
            exit_price=exit_price,
            gross_pnl=gross_pnl,
            fees=fees,
            funding=funding,
            net_pnl=net_pnl,
            reason=reason,
        )

    async def _send_order(
        self,
        side: str,
        amount: float,
        order_type: str,
        price: Optional[float],
        *,
        order_book: Optional[dict[str, Any]],
    ) -> OrderResult:
        started = monotonic_now()
        if self.mock_trading:
            result = self._simulate_order(
                side=side,
                amount=amount,
                order_type=order_type,
                price=price,
                order_book=order_book,
            )
            LOGGER.info(
                "MOCK ORDER symbol=%s side=%s type=%s status=%s amount=%.8f filled=%.8f avg_price=%s fee=%.8f slippage=%s reason=%s",
                self.symbol,
                side,
                order_type,
                result.status,
                amount,
                result.filled_amount,
                f"{result.average_price:.8f}" if result.average_price is not None else "n/a",
                result.fee,
                f"{result.slippage_bps:.2f}bps" if result.slippage_bps is not None else "n/a",
                result.reason,
            )
            await asyncio.sleep(0)
            result.latency_ms = (monotonic_now() - started) * 1000.0
            if result.latency_ms > self.max_order_latency_ms and result.status == "filled":
                result.status = "canceled"
                result.reason = "latency_timeout"
                result.filled_amount = 0.0
                result.average_price = None
                result.fee = 0.0
            if self.health is not None:
                self.health.increment(f"orders_{result.status}")
            if self.event_journal is not None:
                self.event_journal.write(
                    "order",
                    symbol=self.symbol,
                    side=side,
                    order_type=order_type,
                    order=asdict(result),
                )
            return result
        raise RuntimeError("Real order execution is intentionally not implemented.")

    def _simulate_order(
        self,
        *,
        side: str,
        amount: float,
        order_type: str,
        price: Optional[float],
        order_book: Optional[dict[str, Any]],
    ) -> OrderResult:
        order_id = str(uuid.uuid4())
        normalized_amount = self.market_rules.normalize_amount(amount)
        normalized_price = self.market_rules.normalize_price(price)
        validation_reason = self.market_rules.validate_order(
            amount=normalized_amount,
            price=normalized_price,
        )
        if validation_reason is not None:
            return OrderResult(
                order_id=order_id,
                status="rejected",
                side=side,
                requested_amount=amount,
                filled_amount=0.0,
                average_price=None,
                fee=0.0,
                slippage_bps=None,
                reason=validation_reason,
            )

        fill_amount, average_price, slippage_bps = self._simulate_book_fill(
            order_book,
            side=side,
            amount=normalized_amount,
        )
        if average_price is None and normalized_price is not None:
            fill_amount = normalized_amount
            average_price = normalized_price
            slippage_bps = 0.0
        fill_fraction = fill_amount / normalized_amount if normalized_amount > 0 else 0.0
        if fill_fraction <= 0:
            status = "canceled" if "ioc" in order_type else "rejected"
            reason = "no_liquidity"
        elif "ioc" in order_type and fill_fraction < self.min_ioc_fill_fraction:
            status = "canceled"
            reason = "ioc_underfilled"
        elif fill_fraction < 1:
            status = "partial"
            reason = "partial_fill"
        else:
            status = "filled"
            reason = None
        fee = self.execution_costs.fee(amount=fill_amount, price=average_price)
        return OrderResult(
            order_id=order_id,
            status=status,
            side=side,
            requested_amount=normalized_amount,
            filled_amount=fill_amount if status != "canceled" else 0.0,
            average_price=average_price if status != "canceled" else None,
            fee=fee if status != "canceled" else 0.0,
            slippage_bps=slippage_bps,
            reason=reason,
        )

    def _simulate_book_fill(
        self,
        order_book: Optional[dict[str, Any]],
        *,
        side: str,
        amount: float,
    ) -> tuple[float, Optional[float], Optional[float]]:
        if not order_book:
            return 0.0, None, None
        levels = order_book.get("asks") if side == "buy" else order_book.get("bids")
        if not levels:
            return 0.0, None, None
        remaining = amount
        filled = 0.0
        notional = 0.0
        top_price: Optional[float] = None
        for level in levels:
            if not isinstance(level, (list, tuple)) or len(level) < 2:
                continue
            level_price = self._as_positive_float(level[0])
            available = self._as_positive_float(level[1])
            if level_price is None or available is None:
                continue
            if top_price is None:
                top_price = level_price
            take = min(remaining, available)
            filled += take
            notional += take * level_price
            remaining -= take
            if remaining <= 1e-12:
                break
        if filled <= 0 or top_price is None:
            return 0.0, None, None
        average_price = notional / filled
        if side == "buy":
            slippage_bps = max(0.0, (average_price - top_price) / top_price * 10_000.0)
        else:
            slippage_bps = max(0.0, (top_price - average_price) / top_price * 10_000.0)
        return filled, average_price, slippage_bps


class MicroPumpDumpBot:
    def __init__(
        self,
        *,
        exchange_id: str,
        symbol: str,
        order_amount: float,
        baseline_seconds: float,
        risk_manager: Optional[RiskManager] = None,
        entry_enabled: bool = True,
        entry_direction: str = "pump",
        require_liquidation_spike: bool = False,
        max_entry_slippage_bps: float = 25.0,
        market_rules: Optional[MarketRules] = None,
        execution_costs: Optional[ExecutionCosts] = None,
        max_stream_staleness_seconds: float = 5.0,
        max_order_latency_ms: float = 250.0,
        min_ioc_fill_fraction: float = 0.95,
        liquidation_confidence_boost: float = 0.85,
        health: Optional[HealthMonitor] = None,
        paper_account: Optional[PaperAccount] = None,
        event_journal: Optional[EventJournal] = None,
    ) -> None:
        self.health = health or HealthMonitor()
        self.trade_queue: asyncio.Queue[TradeTick] = asyncio.Queue(maxsize=5_000)
        self.order_book_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
        self.liquidation_queue: asyncio.Queue[LiquidationTick] = asyncio.Queue(maxsize=1_000)
        self.streams = StreamManager(
            exchange_id,
            symbol,
            self.trade_queue,
            self.order_book_queue,
            self.liquidation_queue,
            exchange_options=exchange_options,
            health=self.health,
        )
        self.metrics = MetricsCalculator(baseline_seconds=baseline_seconds)
        self.execution = ExecutionEngine(
            symbol,
            order_amount=order_amount,
            risk_manager=risk_manager,
            entry_enabled=entry_enabled,
            entry_direction=entry_direction,
            require_liquidation_spike=require_liquidation_spike,
            max_entry_slippage_bps=max_entry_slippage_bps,
            market_rules=market_rules,
            execution_costs=execution_costs,
            max_stream_staleness_seconds=max_stream_staleness_seconds,
            max_order_latency_ms=max_order_latency_ms,
            min_ioc_fill_fraction=min_ioc_fill_fraction,
            liquidation_confidence_boost=liquidation_confidence_boost,
            health=self.health,
            paper_account=paper_account,
            event_journal=event_journal,
        )
        self._stop = asyncio.Event()
        self._last_price: Optional[float] = None

    async def set_entry_gate(self, *, enabled: bool, direction: str) -> None:
        await self.execution.set_entry_gate(enabled=enabled, direction=direction)

    async def run(self) -> None:
        await self.streams.start()
        tasks = [
            asyncio.create_task(self._consume_trades(), name="consume-trades"),
            asyncio.create_task(self._consume_order_books(), name="consume-order-books"),
            asyncio.create_task(self._consume_liquidations(), name="consume-liquidations"),
            asyncio.create_task(self._log_metrics(), name="log-metrics"),
        ]
        try:
            await self._stop.wait()
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await task
            await self.streams.stop()

    def stop(self) -> None:
        self._stop.set()

    async def _consume_trades(self) -> None:
        while True:
            trade = await self.trade_queue.get()
            try:
                self._last_price = trade.price or self._last_price
                self.health.increment("trades")
                snapshot = self.metrics.on_trade(trade)
                await self.execution.on_metrics(
                    snapshot,
                    last_price=self._last_price,
                    order_book=self.metrics.last_order_book,
                )
            finally:
                self.trade_queue.task_done()

    async def _consume_order_books(self) -> None:
        while True:
            order_book = await self.order_book_queue.get()
            try:
                snapshot = self.metrics.on_order_book(order_book)
                self.health.increment("order_books")
                await self.execution.on_metrics(
                    snapshot,
                    last_price=self._last_price,
                    order_book=self.metrics.last_order_book,
                )
            finally:
                self.order_book_queue.task_done()

    async def _consume_liquidations(self) -> None:
        while True:
            liquidation = await self.liquidation_queue.get()
            try:
                snapshot = self.metrics.on_liquidation(liquidation)
                self.health.increment("liquidations")
                await self.execution.on_metrics(
                    snapshot,
                    last_price=self._last_price,
                    order_book=self.metrics.last_order_book,
                )
            finally:
                self.liquidation_queue.task_done()

    async def _log_metrics(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            snapshot = self.metrics.sample_baseline()
            baseline_status = "ready" if snapshot.baseline_ready else "warming"
            LOGGER.info(
                "metrics speed_3s=%.6f cvd_3s=%.6f cvd_1s=%.6f obi=%.3f short_liq_3s=%.6f long_liq_3s=%.6f liq_short_spike=%s liq_long_spike=%s baseline=%s entry_enabled=%s entry_direction=%s trade_age=%s order_book_age=%s median_speed=%s median_obi=%s realized_pnl=%.8f",
                snapshot.speed_3s,
                snapshot.cvd_3s,
                snapshot.cvd_1s,
                snapshot.obi_top5,
                snapshot.liquidation_short_volume_3s,
                snapshot.liquidation_long_volume_3s,
                snapshot.liquidation_short_spike,
                snapshot.liquidation_long_spike,
                baseline_status,
                self.execution.entry_enabled,
                self.execution.entry_direction,
                self._format_optional(snapshot.trade_age_seconds),
                self._format_optional(snapshot.order_book_age_seconds),
                self._format_optional(snapshot.median_speed),
                self._format_optional(snapshot.median_obi),
                self.execution.realized_pnl,
            )
            self.health.set_gauge("realized_pnl", self.execution.realized_pnl)
            self.health.set_gauge("baseline_ready", 1.0 if snapshot.baseline_ready else 0.0)
            await self.execution.on_metrics(
                snapshot,
                last_price=self._last_price,
                order_book=self.metrics.last_order_book,
            )

    def _format_optional(self, value: Optional[float]) -> str:
        return "n/a" if value is None else f"{value:.6f}"


@dataclass
class HotSymbolWorker:
    symbol: str
    bot: MicroPumpDumpBot
    task: asyncio.Task[None]
    last_seen_at: float
    direction: str


class WarmPoolManager:
    """Runs deep streams for a warm pool and gates entries to the hotlist."""

    def __init__(
        self,
        *,
        exchange_id: str,
        order_amount: float,
        baseline_seconds: float,
        risk_manager: RiskManager,
        max_hot_symbols: int = 5,
        max_warm_symbols: int = 30,
        min_linger_seconds: float = 30.0,
        require_liquidation_spike: bool = False,
        max_entry_slippage_bps: float = 25.0,
        market_rules: Optional[MarketRules] = None,
        execution_costs: Optional[ExecutionCosts] = None,
        max_stream_staleness_seconds: float = 5.0,
        max_order_latency_ms: float = 250.0,
        min_ioc_fill_fraction: float = 0.95,
        liquidation_confidence_boost: float = 0.85,
        exchange_options: Optional[dict[str, Any]] = None,
        state_store: Optional[StateStore] = None,
        health: Optional[HealthMonitor] = None,
        paper_account: Optional[PaperAccount] = None,
        event_journal: Optional[EventJournal] = None,
    ) -> None:
        self.exchange_id = exchange_id
        self.order_amount = order_amount
        self.baseline_seconds = baseline_seconds
        self.risk_manager = risk_manager
        self.max_hot_symbols = max_hot_symbols
        self.max_warm_symbols = max(max_warm_symbols, max_hot_symbols)
        self.min_linger_seconds = min_linger_seconds
        self.require_liquidation_spike = require_liquidation_spike
        self.max_entry_slippage_bps = max_entry_slippage_bps
        self.market_rules = market_rules or MarketRules()
        self.execution_costs = execution_costs or ExecutionCosts()
        self.max_stream_staleness_seconds = max_stream_staleness_seconds
        self.max_order_latency_ms = max_order_latency_ms
        self.min_ioc_fill_fraction = min_ioc_fill_fraction
        self.liquidation_confidence_boost = liquidation_confidence_boost
        self.exchange_options = exchange_options or {}
        self.state_store = state_store
        self.health = health or HealthMonitor()
        self.paper_account = paper_account
        self.event_journal = event_journal
        self.workers: dict[str, HotSymbolWorker] = {}

    async def sync(self, candidates: list[CandidateSnapshot]) -> None:
        now = asyncio.get_running_loop().time()
        warm_candidates = candidates[: self.max_warm_symbols]
        hot_candidates = candidates[: self.max_hot_symbols]
        warm_symbols = [candidate.symbol for candidate in warm_candidates]
        hot_set = {candidate.symbol for candidate in hot_candidates}
        warm_set = set(warm_symbols)
        direction_by_symbol = {
            candidate.symbol: candidate.direction for candidate in warm_candidates
        }

        for symbol in warm_symbols:
            direction = direction_by_symbol[symbol]
            worker = self.workers.get(symbol)
            if worker is not None:
                worker.last_seen_at = now
                worker.direction = direction
                await worker.bot.set_entry_gate(
                    enabled=symbol in hot_set,
                    direction=direction,
                )
                continue
            await self._start_worker(
                symbol,
                now,
                entry_enabled=symbol in hot_set,
                direction=direction,
            )

        for symbol, worker in list(self.workers.items()):
            if symbol in warm_set:
                continue
            await worker.bot.set_entry_gate(enabled=False, direction=worker.direction)
            if worker.bot.execution.position is not None:
                continue
            if now - worker.last_seen_at < self.min_linger_seconds:
                continue
            await self._stop_worker(symbol)

    async def stop_all(self) -> None:
        for symbol in list(self.workers):
            await self._stop_worker(symbol)

    async def _start_worker(
        self,
        symbol: str,
        now: float,
        *,
        entry_enabled: bool,
        direction: str,
    ) -> None:
        LOGGER.warning(
            "WARMPOOL ADD symbol=%s direction=%s entry_enabled=%s starting deep microstructure streams",
            symbol,
            direction,
            entry_enabled,
        )
        bot = MicroPumpDumpBot(
            exchange_id=self.exchange_id,
            symbol=symbol,
            order_amount=self.order_amount,
            baseline_seconds=self.baseline_seconds,
            risk_manager=self.risk_manager,
            entry_enabled=entry_enabled,
            entry_direction=direction,
            require_liquidation_spike=self.require_liquidation_spike,
            max_entry_slippage_bps=self.max_entry_slippage_bps,
            market_rules=self.market_rules,
            execution_costs=self.execution_costs,
            max_stream_staleness_seconds=self.max_stream_staleness_seconds,
            max_order_latency_ms=self.max_order_latency_ms,
            min_ioc_fill_fraction=self.min_ioc_fill_fraction,
            liquidation_confidence_boost=self.liquidation_confidence_boost,
            exchange_options=self.exchange_options,
            health=self.health,
            paper_account=self.paper_account,
            event_journal=self.event_journal,
        )
        saved_worker_state = self._saved_worker_state(symbol)
        if saved_worker_state:
            await bot.execution.import_state(saved_worker_state)
        task = asyncio.create_task(bot.run(), name=f"deep-worker-{symbol}")
        task.add_done_callback(
            lambda done_task, worker_symbol=symbol: self._on_worker_done(
                worker_symbol,
                done_task,
            )
        )
        self.workers[symbol] = HotSymbolWorker(
            symbol=symbol,
            bot=bot,
            task=task,
            last_seen_at=now,
            direction=direction,
        )

    async def _stop_worker(self, symbol: str) -> None:
        worker = self.workers.pop(symbol, None)
        if worker is None:
            return
        LOGGER.warning("WARMPOOL DROP symbol=%s stopping deep microstructure streams", symbol)
        worker.bot.stop()
        try:
            await asyncio.wait_for(worker.task, timeout=10.0)
        except asyncio.TimeoutError:
            worker.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker.task

    def _on_worker_done(self, symbol: str, task: asyncio.Task[None]) -> None:
        worker = self.workers.get(symbol)
        if worker is not None and worker.task is task:
            self.workers.pop(symbol, None)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            LOGGER.error("deep worker crashed symbol=%s error=%r", symbol, exc)

    def _saved_worker_state(self, symbol: str) -> dict[str, Any]:
        if self.state_store is None:
            return {}
        workers = self.state_store.state.get("workers", {})
        if not isinstance(workers, dict):
            return {}
        saved = workers.get(symbol, {})
        return saved if isinstance(saved, dict) else {}

    async def export_state(self) -> dict[str, Any]:
        workers: dict[str, Any] = {}
        positions: dict[str, Any] = {}
        for symbol, worker in list(self.workers.items()):
            worker_state = await worker.bot.execution.export_state()
            metrics_snapshot = worker.bot.metrics.snapshot()
            mark_price = self._mark_price(worker.bot.metrics.last_order_book, worker.bot._last_price)
            workers[symbol] = {
                **worker_state,
                "last_seen_at": worker.last_seen_at,
                "direction": worker.direction,
                "last_price": worker.bot._last_price,
                "metrics": asdict(metrics_snapshot),
            }
            if worker.bot.execution.position is not None:
                if self.paper_account is not None:
                    positions[symbol] = self.paper_account.enrich_position(
                        symbol=symbol,
                        position=worker.bot.execution.position,
                        mark_price=mark_price,
                        last_price=worker.bot._last_price,
                    )
                else:
                    positions[symbol] = {
                        **asdict(worker.bot.execution.position),
                        "symbol": symbol,
                        "mark_price": mark_price,
                        "last_price": worker.bot._last_price,
                    }
        return {
            "workers": workers,
            "positions": positions,
            "active_workers": len(self.workers),
        }

    def _mark_price(
        self,
        order_book: Optional[dict[str, Any]],
        last_price: Optional[float],
    ) -> Optional[float]:
        if not order_book:
            return last_price
        bids = order_book.get("bids") or []
        asks = order_book.get("asks") or []
        bid = self._level_price(bids[0]) if bids else None
        ask = self._level_price(asks[0]) if asks else None
        if bid is not None and ask is not None:
            return (bid + ask) / 2.0
        return bid or ask or last_price

    def _level_price(self, level: Any) -> Optional[float]:
        if not isinstance(level, (list, tuple)) or not level:
            return None
        try:
            price = float(level[0])
        except (TypeError, ValueError):
            return None
        if price <= 0 or math.isnan(price) or math.isinf(price):
            return None
        return price


class ScanningPumpDumpBot:
    """Orchestrates broad market scan and warm-pool deep workers."""

    def __init__(
        self,
        *,
        exchange_id: str,
        quote: str,
        order_amount: float,
        baseline_seconds: float,
        max_markets: int,
        min_quote_volume: float,
        hotlist_size: int,
        warm_pool_size: int,
        min_candidate_score: float,
        max_open_positions: int,
        symbol_cooldown_seconds: float,
        rescore_interval: float,
        require_liquidation_spike: bool,
        max_entry_slippage_bps: float,
        market_rules: Optional[MarketRules] = None,
        execution_costs: Optional[ExecutionCosts] = None,
        max_stream_staleness_seconds: float = 5.0,
        max_order_latency_ms: float = 250.0,
        min_ioc_fill_fraction: float = 0.95,
        liquidation_confidence_boost: float = 0.85,
        exchange_options: Optional[dict[str, Any]] = None,
        state_path: Optional[str] = None,
        state_flush_interval: float = 5.0,
        initial_balance: float = 1_000.0,
        paper_leverage: float = 3.0,
        maintenance_margin_bps: float = 50.0,
        event_log_path: Optional[str] = None,
        web_enabled: bool = True,
        web_host: str = "127.0.0.1",
        web_port: int = 8765,
    ) -> None:
        self.health = HealthMonitor()
        self.state_store = StateStore(state_path)
        self.event_journal = EventJournal(event_log_path)
        self.paper_account = PaperAccount(
            initial_balance=initial_balance,
            leverage=paper_leverage,
            maintenance_margin_bps=maintenance_margin_bps,
        )
        self.paper_account.import_state(self.state_store.state.get("paper_account", {}))
        self.scanner = BroadMarketScanner(
            exchange_id=exchange_id,
            quote=quote,
            max_markets=max_markets,
            min_quote_volume=min_quote_volume,
            hotlist_size=max(hotlist_size, warm_pool_size),
            min_candidate_score=min_candidate_score,
            exchange_options=exchange_options,
            health=self.health,
        )
        self.risk_manager = RiskManager(
            max_open_positions=max_open_positions,
            symbol_cooldown_seconds=symbol_cooldown_seconds,
        )
        self.hotset = WarmPoolManager(
            exchange_id=exchange_id,
            order_amount=order_amount,
            baseline_seconds=baseline_seconds,
            risk_manager=self.risk_manager,
            max_hot_symbols=hotlist_size,
            max_warm_symbols=warm_pool_size,
            require_liquidation_spike=require_liquidation_spike,
            max_entry_slippage_bps=max_entry_slippage_bps,
            market_rules=market_rules,
            execution_costs=execution_costs,
            max_stream_staleness_seconds=max_stream_staleness_seconds,
            max_order_latency_ms=max_order_latency_ms,
            min_ioc_fill_fraction=min_ioc_fill_fraction,
            liquidation_confidence_boost=liquidation_confidence_boost,
            exchange_options=exchange_options,
            state_store=self.state_store,
            health=self.health,
            paper_account=self.paper_account,
            event_journal=self.event_journal,
        )
        self.hotlist_size = hotlist_size
        self.warm_pool_size = warm_pool_size
        self.rescore_interval = rescore_interval
        self.state_flush_interval = state_flush_interval
        self.event_log_path = event_log_path
        self.dashboard: Optional[DashboardServer] = None
        if web_enabled and state_path:
            self.dashboard = DashboardServer(
                state_path=state_path,
                event_log_path=event_log_path,
                host=web_host,
                port=web_port,
            )
        self._stop = asyncio.Event()

    async def run(self) -> None:
        await self.risk_manager.import_state(self.state_store.state.get("risk", {}))
        rebalance_task: Optional[asyncio.Task[None]] = None
        state_task: Optional[asyncio.Task[None]] = None
        had_error = False
        if self.dashboard is not None:
            self.dashboard.start()
        try:
            await self._flush_state(status="starting")
            await self.scanner.start()
            rebalance_task = asyncio.create_task(self._rebalance_loop(), name="warm-pool-rebalance")
            state_task = asyncio.create_task(self._state_loop(), name="state-flush")
            await self._stop.wait()
        except Exception as exc:
            had_error = True
            LOGGER.exception("paper scanner stopped by startup/runtime error")
            await self._write_error_state(exc)
            if self.dashboard is None:
                raise
            LOGGER.error(
                "dashboard remains online after startup error; press Ctrl+C to stop"
            )
            await self._stop.wait()
        finally:
            if rebalance_task is not None:
                rebalance_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await rebalance_task
            if state_task is not None:
                state_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await state_task
            if not had_error:
                with contextlib.suppress(Exception):
                    await self._flush_state(status="stopped" if self._stop.is_set() else "stopping")
            with contextlib.suppress(Exception):
                await self.hotset.stop_all()
            with contextlib.suppress(Exception):
                await self.scanner.stop()
            if self.dashboard is not None:
                self.dashboard.stop()

    def stop(self) -> None:
        self._stop.set()

    async def _rebalance_loop(self) -> None:
        while True:
            await asyncio.sleep(self.rescore_interval)
            candidates = await self.scanner.top_candidates()
            if candidates:
                LOGGER.info(
                    "scanner hotlist %s",
                    " | ".join(
                        f"{candidate.symbol}:{candidate.direction},score={candidate.score:.2f},ret={candidate.short_return:.2%},volx={candidate.relative_volume_acceleration:.2f},spread={candidate.spread_bps:.1f}bps"
                        for candidate in candidates[: self.hotlist_size]
                    ),
                )
                if len(candidates) > self.hotlist_size:
                    LOGGER.info(
                        "scanner warm_pool_tail %s",
                        " | ".join(
                            f"{candidate.symbol}:{candidate.direction},score={candidate.score:.2f},ret={candidate.short_return:.2%}"
                            for candidate in candidates[
                                self.hotlist_size : min(len(candidates), self.warm_pool_size)
                            ][:10]
                        ),
                    )
            else:
                LOGGER.info("scanner hotlist empty")
            self.event_journal.write(
                "scanner_rebalance",
                hotlist=[asdict(candidate) for candidate in candidates[: self.hotlist_size]],
                warm_pool=[asdict(candidate) for candidate in candidates[: self.warm_pool_size]],
            )
            await self.hotset.sync(candidates)
            self.health.set_gauge("warm_workers", float(len(self.hotset.workers)))
            self.health.set_gauge("hot_candidates", float(min(len(candidates), self.hotlist_size)))

    async def _state_loop(self) -> None:
        while True:
            await asyncio.sleep(self.state_flush_interval)
            await self._flush_state()

    async def _flush_state(self, *, status: str = "running") -> None:
        candidates = await self.scanner.top_candidates()
        warm_state = await self.hotset.export_state()
        positions = list(warm_state["positions"].values())
        trade_history = self._merge_trade_history(warm_state["workers"])
        account_snapshot = self.paper_account.snapshot(positions)
        self.state_store.save(
            {
                "schema": 2,
                "status": status,
                "saved_at": time.time(),
                "risk": await self.risk_manager.export_state(),
                "workers": warm_state["workers"],
                "positions": warm_state["positions"],
                "trade_history": trade_history,
                "paper_account": self.paper_account.export_state(),
                "account": account_snapshot,
                "dashboard": {
                    "scanner_candidates": [asdict(candidate) for candidate in candidates],
                    "hotlist": [asdict(candidate) for candidate in candidates[: self.hotlist_size]],
                    "warm_pool": [asdict(candidate) for candidate in candidates[: self.warm_pool_size]],
                    "positions": positions,
                    "event_log_path": self.event_log_path,
                },
                "health": self.health.snapshot(),
            }
        )
        self.event_journal.write(
            "state_flush",
            status=status,
            equity=account_snapshot["equity"],
            unrealized_pnl=account_snapshot["unrealized_pnl"],
            positions=len(positions),
            trades=len(trade_history),
        )

    async def _write_error_state(self, exc: BaseException) -> None:
        positions: list[dict[str, Any]] = []
        with contextlib.suppress(Exception):
            warm_state = await self.hotset.export_state()
            positions = list(warm_state["positions"].values())
        account_snapshot = self.paper_account.snapshot(positions)
        error = {
            "type": type(exc).__name__,
            "message": str(exc),
        }
        self.state_store.save(
            {
                "schema": 2,
                "status": "startup_error",
                "saved_at": time.time(),
                "risk": await self.risk_manager.export_state(),
                "workers": {},
                "positions": {},
                "trade_history": self._merge_trade_history({}),
                "paper_account": self.paper_account.export_state(),
                "account": account_snapshot,
                "dashboard": {
                    "scanner_candidates": [],
                    "hotlist": [],
                    "warm_pool": [],
                    "positions": positions,
                    "event_log_path": self.event_log_path,
                    "error": error,
                },
                "health": self.health.snapshot(),
                "error": error,
            }
        )
        self.event_journal.write("startup_error", **error)

    def _merge_trade_history(self, workers: dict[str, Any]) -> list[dict[str, Any]]:
        by_key: dict[str, dict[str, Any]] = {}
        previous = self.state_store.state.get("trade_history", [])
        sources = previous if isinstance(previous, list) else []
        for item in sources:
            if isinstance(item, dict):
                by_key[self._trade_key(item)] = item
        for worker_state in workers.values():
            if not isinstance(worker_state, dict):
                continue
            history = worker_state.get("trade_history", [])
            if not isinstance(history, list):
                continue
            for item in history:
                if isinstance(item, dict):
                    by_key[self._trade_key(item)] = item
        merged = list(by_key.values())
        merged.sort(key=lambda trade: float(trade.get("exit_time", 0.0)))
        return merged[-1_000:]

    def _trade_key(self, item: dict[str, Any]) -> str:
        return "|".join(
            [
                str(item.get("symbol", "")),
                str(item.get("side", "")),
                str(item.get("entry_time", "")),
                str(item.get("exit_time", "")),
                str(item.get("net_pnl", "")),
            ]
        )


class ReplayRunner:
    """Replays historical WebSocket-like events through the live signal stack."""

    def __init__(
        self,
        *,
        path: str,
        symbol: str,
        order_amount: float,
        baseline_seconds: float,
        entry_direction: str,
        require_liquidation_spike: bool,
        max_entry_slippage_bps: float,
        market_rules: MarketRules,
        execution_costs: ExecutionCosts,
        max_stream_staleness_seconds: float,
        max_order_latency_ms: float,
        min_ioc_fill_fraction: float,
        liquidation_confidence_boost: float,
    ) -> None:
        self.path = path
        self.symbol = symbol
        self.metrics = MetricsCalculator(baseline_seconds=baseline_seconds)
        self.health = HealthMonitor()
        self.execution = ExecutionEngine(
            symbol,
            order_amount=order_amount,
            risk_manager=RiskManager(max_open_positions=1),
            entry_enabled=True,
            entry_direction=entry_direction,
            require_liquidation_spike=require_liquidation_spike,
            max_entry_slippage_bps=max_entry_slippage_bps,
            market_rules=market_rules,
            execution_costs=execution_costs,
            max_stream_staleness_seconds=max_stream_staleness_seconds,
            max_order_latency_ms=max_order_latency_ms,
            min_ioc_fill_fraction=min_ioc_fill_fraction,
            liquidation_confidence_boost=liquidation_confidence_boost,
            health=self.health,
        )
        self._last_price: Optional[float] = None
        self._events_seen = 0

    async def run(self) -> None:
        first_ts: Optional[float] = None
        for event in self._iter_events():
            event_type = str(event.get("type", "")).lower()
            symbol = event.get("symbol", self.symbol)
            if symbol != self.symbol:
                continue
            now = self._event_time(event)
            if first_ts is None:
                first_ts = now
                self.metrics.started_at = now
            self._events_seen += 1
            snapshot: Optional[MetricsSnapshot] = None
            if event_type == "trade":
                self.health.increment("replay_trades")
                trade = TradeTick(
                    received_at=now,
                    exchange_ts=self._optional_int(event.get("exchange_ts")),
                    side=str(event.get("side", "")).lower(),
                    amount=self._as_float(event.get("amount")),
                    price=self._optional_float(event.get("price")),
                )
                self._last_price = trade.price or self._last_price
                snapshot = self.metrics.on_trade(trade)
            elif event_type in {"order_book", "book", "l2"}:
                self.health.increment("replay_order_books")
                order_book = {
                    "bids": self._levels(event.get("bids")),
                    "asks": self._levels(event.get("asks")),
                }
                snapshot = self.metrics.on_order_book(order_book, now=now)
            elif event_type == "liquidation":
                self.health.increment("replay_liquidations")
                liquidation = LiquidationTick(
                    received_at=now,
                    exchange_ts=self._optional_int(event.get("exchange_ts")),
                    side=str(event.get("side", "")).lower(),
                    amount=self._as_float(event.get("amount")),
                    price=self._optional_float(event.get("price")),
                )
                snapshot = self.metrics.on_liquidation(liquidation)
            else:
                continue

            self.metrics.sample_baseline_at(now)
            if snapshot is not None:
                await self.execution.on_metrics(
                    snapshot,
                    last_price=self._last_price,
                    order_book=self.metrics.last_order_book,
                )

        LOGGER.warning(
            "REPLAY DONE symbol=%s events=%d trades=%d realized_pnl=%.8f health=%s",
            self.symbol,
            self._events_seen,
            len(self.execution.trade_history),
            self.execution.realized_pnl,
            json.dumps(self.health.snapshot(), sort_keys=True),
        )

    def _iter_events(self) -> Iterable[dict[str, Any]]:
        path = Path(self.path)
        if path.suffix.lower() == ".csv":
            with open(path, "r", encoding="utf-8", newline="") as file:
                for row in csv.DictReader(file):
                    yield dict(row)
            return
        with open(path, "r", encoding="utf-8") as file:
            for line in file:
                line = line.strip()
                if not line:
                    continue
                payload = json.loads(line)
                if isinstance(payload, dict):
                    yield payload

    def _event_time(self, event: dict[str, Any]) -> float:
        raw = event.get("received_at") or event.get("timestamp") or event.get("ts")
        value = self._as_float(raw)
        if value > 1_000_000_000_000:
            return value / 1000.0
        return value

    def _levels(self, value: Any) -> list[Any]:
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
            except json.JSONDecodeError:
                return []
            return parsed if isinstance(parsed, list) else []
        return value if isinstance(value, list) else []

    def _as_float(self, value: Any) -> float:
        try:
            result = float(value)
        except (TypeError, ValueError):
            return 0.0
        if math.isnan(result) or math.isinf(result):
            return 0.0
        return result

    def _optional_float(self, value: Any) -> Optional[float]:
        result = self._as_float(value)
        return result if result > 0 else None

    def _optional_int(self, value: Any) -> Optional[int]:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None


def parse_args() -> argparse.Namespace:
    pre_parser = argparse.ArgumentParser(add_help=False)
    pre_parser.add_argument("--config", help="Optional JSON config file")
    pre_args, remaining = pre_parser.parse_known_args()
    config = load_json_file(pre_args.config)

    parser = argparse.ArgumentParser(
        description="Async CCXT.Pro micro pump/momentum scanner bot",
        parents=[pre_parser],
    )
    parser.set_defaults(**config)
    parser.add_argument(
        "--mode",
        choices=("scan", "paper", "single", "replay"),
        default="paper",
        help="paper-scan many markets, run one live symbol, or replay historical events",
    )
    parser.add_argument("--exchange", default="bybit", help="CCXT.Pro exchange id")
    parser.add_argument("--symbol", default="SOL/USDT:USDT", help="Market symbol")
    parser.add_argument("--quote", default="USDT", help="Quote currency for scan mode")
    parser.add_argument("--amount", type=float, default=0.1, help="Mock order amount in base currency")
    parser.add_argument(
        "--baseline-seconds",
        type=float,
        default=300.0,
        help="Warm-up and rolling baseline window in seconds",
    )
    parser.add_argument(
        "--max-markets",
        type=int,
        default=150,
        help="Maximum liquid markets kept by the broad scanner",
    )
    parser.add_argument(
        "--min-quote-volume",
        type=float,
        default=1_000_000.0,
        help="Minimum 24h quote volume for scanner universe",
    )
    parser.add_argument(
        "--hotlist-size",
        type=int,
        default=5,
        help="How many warmed candidates may open mock positions",
    )
    parser.add_argument(
        "--warm-pool-size",
        type=int,
        default=30,
        help="How many scanner candidates keep deep streams warm before they enter the hotlist",
    )
    parser.add_argument(
        "--min-candidate-score",
        type=float,
        default=0.45,
        help="Minimum broad scanner score required to enter the warm pool",
    )
    parser.add_argument(
        "--max-open-positions",
        type=int,
        default=1,
        help="Shared max simultaneous mock positions across scanned symbols",
    )
    parser.add_argument(
        "--symbol-cooldown-seconds",
        type=float,
        default=60.0,
        help="Cooldown after closing a position on a symbol",
    )
    parser.add_argument(
        "--rescore-interval",
        type=float,
        default=2.0,
        help="Seconds between scanner warm-pool rebalances",
    )
    parser.add_argument(
        "--require-liquidation-spike",
        action="store_true",
        help="Require direction-matched liquidation spike before opening a mock position",
    )
    parser.add_argument(
        "--max-entry-slippage-bps",
        type=float,
        default=25.0,
        help="Maximum estimated L2 market-order slippage allowed before entry",
    )
    parser.add_argument(
        "--state-path",
        default="state/bot_state.json",
        help="JSON state file for cooldowns, paper positions, PnL, dashboard, and health",
    )
    parser.add_argument("--state-flush-interval", type=float, default=5.0, help="Seconds between state snapshots")
    parser.add_argument("--initial-balance", type=float, default=1_000.0, help="Paper account starting balance in quote currency")
    parser.add_argument("--paper-leverage", type=float, default=3.0, help="Paper account leverage used for margin/ROE display")
    parser.add_argument("--maintenance-margin-bps", type=float, default=50.0, help="Maintenance margin estimate in bps of notional")
    parser.add_argument("--market-min-amount", type=float, default=0.0, help="Minimum base/contract amount")
    parser.add_argument("--market-min-notional", type=float, default=0.0, help="Minimum quote notional")
    parser.add_argument("--market-amount-step", type=float, default=0.0, help="Amount step size")
    parser.add_argument("--market-price-tick", type=float, default=0.0, help="Price tick size")
    parser.add_argument("--market-contract-size", type=float, default=1.0, help="Contract size multiplier")
    parser.add_argument("--taker-fee-bps", type=float, default=6.0, help="Taker fee in basis points")
    parser.add_argument("--funding-bps-per-hour", type=float, default=0.0, help="Approximate funding cost per hour in bps")
    parser.add_argument("--max-stream-staleness-seconds", type=float, default=5.0, help="Max trade/orderbook age before entry is blocked")
    parser.add_argument("--max-order-latency-ms", type=float, default=250.0, help="Mock order latency timeout")
    parser.add_argument("--min-ioc-fill-fraction", type=float, default=0.95, help="Minimum IOC fill fraction before cancel")
    parser.add_argument("--liquidation-confidence-boost", type=float, default=0.85, help="Multiplier applied to entry thresholds when liquidation confirms direction")
    parser.add_argument("--exchange-timeout-ms", type=int, default=30_000, help="CCXT REST/WebSocket request timeout in milliseconds")
    parser.add_argument("--replay-file", help="JSONL/CSV event file for replay mode")
    parser.add_argument("--replay-direction", choices=("pump", "dump"), default="pump", help="Entry direction for replay mode")
    parser.add_argument("--log-level", default="INFO", help="Python logging level")
    parser.add_argument("--log-path", default="logs/bot.log", help="Text log file path")
    parser.add_argument("--event-log-path", default="logs/events.jsonl", help="Structured JSONL event log path")
    parser.add_argument("--web", dest="web_enabled", action="store_true", default=True, help="Enable built-in dashboard")
    parser.add_argument("--no-web", dest="web_enabled", action="store_false", help="Disable built-in dashboard")
    parser.add_argument("--web-host", default="127.0.0.1", help="Dashboard host")
    parser.add_argument("--web-port", type=int, default=8765, help="Dashboard port")
    parser.set_defaults(**config)
    return parser.parse_args(remaining)


def build_market_rules_from_args(args: argparse.Namespace) -> MarketRules:
    return MarketRules(
        min_amount=args.market_min_amount,
        min_notional=args.market_min_notional,
        amount_step=args.market_amount_step,
        price_tick=args.market_price_tick,
        contract_size=args.market_contract_size,
    )


def build_execution_costs_from_args(args: argparse.Namespace) -> ExecutionCosts:
    return ExecutionCosts(
        taker_fee_bps=args.taker_fee_bps,
        funding_bps_per_hour=args.funding_bps_per_hour,
    )


def build_exchange_options_from_args(args: argparse.Namespace) -> dict[str, Any]:
    raw_options = getattr(args, "exchange_options", {})
    exchange_options = dict(raw_options) if isinstance(raw_options, dict) else {}
    if args.exchange_timeout_ms > 0:
        exchange_options["timeout"] = args.exchange_timeout_ms
    return exchange_options


def setup_logging(*, level_name: str, log_path: Optional[str]) -> None:
    level = getattr(logging, str(level_name).upper(), logging.INFO)
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if log_path:
        path = Path(log_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(path, encoding="utf-8"))
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=handlers,
        force=True,
    )


async def async_main() -> None:
    args = parse_args()
    setup_logging(level_name=args.log_level, log_path=args.log_path)
    market_rules = build_market_rules_from_args(args)
    execution_costs = build_execution_costs_from_args(args)
    exchange_options = build_exchange_options_from_args(args)
    if args.mode == "single":
        event_journal = EventJournal(args.event_log_path)
        paper_account = PaperAccount(
            initial_balance=args.initial_balance,
            leverage=args.paper_leverage,
            maintenance_margin_bps=args.maintenance_margin_bps,
        )
        bot = MicroPumpDumpBot(
            exchange_id=args.exchange,
            symbol=args.symbol,
            order_amount=args.amount,
            baseline_seconds=args.baseline_seconds,
            entry_enabled=True,
            entry_direction="pump",
            require_liquidation_spike=args.require_liquidation_spike,
            max_entry_slippage_bps=args.max_entry_slippage_bps,
            market_rules=market_rules,
            execution_costs=execution_costs,
            max_stream_staleness_seconds=args.max_stream_staleness_seconds,
            max_order_latency_ms=args.max_order_latency_ms,
            min_ioc_fill_fraction=args.min_ioc_fill_fraction,
            liquidation_confidence_boost=args.liquidation_confidence_boost,
            exchange_options=exchange_options,
            paper_account=paper_account,
            event_journal=event_journal,
        )
    elif args.mode == "replay":
        if not args.replay_file:
            raise RuntimeError("--replay-file is required in replay mode")
        runner = ReplayRunner(
            path=args.replay_file,
            symbol=args.symbol,
            order_amount=args.amount,
            baseline_seconds=args.baseline_seconds,
            entry_direction=args.replay_direction,
            require_liquidation_spike=args.require_liquidation_spike,
            max_entry_slippage_bps=args.max_entry_slippage_bps,
            market_rules=market_rules,
            execution_costs=execution_costs,
            max_stream_staleness_seconds=args.max_stream_staleness_seconds,
            max_order_latency_ms=args.max_order_latency_ms,
            min_ioc_fill_fraction=args.min_ioc_fill_fraction,
            liquidation_confidence_boost=args.liquidation_confidence_boost,
        )
        await runner.run()
        return
    else:
        bot = ScanningPumpDumpBot(
            exchange_id=args.exchange,
            quote=args.quote,
            order_amount=args.amount,
            baseline_seconds=args.baseline_seconds,
            max_markets=args.max_markets,
            min_quote_volume=args.min_quote_volume,
            hotlist_size=args.hotlist_size,
            warm_pool_size=args.warm_pool_size,
            min_candidate_score=args.min_candidate_score,
            max_open_positions=args.max_open_positions,
            symbol_cooldown_seconds=args.symbol_cooldown_seconds,
            rescore_interval=args.rescore_interval,
            require_liquidation_spike=args.require_liquidation_spike,
            max_entry_slippage_bps=args.max_entry_slippage_bps,
            market_rules=market_rules,
            execution_costs=execution_costs,
            max_stream_staleness_seconds=args.max_stream_staleness_seconds,
            max_order_latency_ms=args.max_order_latency_ms,
            min_ioc_fill_fraction=args.min_ioc_fill_fraction,
            liquidation_confidence_boost=args.liquidation_confidence_boost,
            exchange_options=exchange_options,
            state_path=args.state_path,
            state_flush_interval=args.state_flush_interval,
            initial_balance=args.initial_balance,
            paper_leverage=args.paper_leverage,
            maintenance_margin_bps=args.maintenance_margin_bps,
            event_log_path=args.event_log_path,
            web_enabled=args.web_enabled,
            web_host=args.web_host,
            web_port=args.web_port,
        )
    try:
        await bot.run()
    except KeyboardInterrupt:
        LOGGER.info("keyboard interrupt; shutting down")
        bot.stop()


if __name__ == "__main__":
    asyncio.run(async_main())
