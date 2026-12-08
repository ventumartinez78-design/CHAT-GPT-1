"""PRE-PUMP ENGINE V3 (v3.1: correcciones de datos + diagnóstico)
Multi-exchange USDT perpetual-futures market scanner.
Public market data only. No order placement and no private API keys.
"""
from __future__ import annotations

import asyncio
import json
import gzip
import logging
import os
import re
import time
from contextlib import asynccontextmanager
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any

import aiohttp
import websockets
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
import uvicorn

load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
log = logging.getLogger("pre_pump_v3")

# ------------------------------- configuration -------------------------------
QUOTE = os.getenv("QUOTE_ASSET", "USDT").upper()
EXCHANGES = [x.strip().lower() for x in os.getenv("EXCHANGES", "binance,bybit,okx,bingx").split(",") if x.strip()]
MAX_SYMBOLS = int(os.getenv("MAX_SYMBOLS_PER_EXCHANGE", "80"))
UNIVERSE_REFRESH = int(os.getenv("UNIVERSE_REFRESH_SECONDS", "900"))
MIN_24H_TURNOVER = float(os.getenv("MIN_24H_TURNOVER_USDT", "3000000"))
OKX_REST_BASE = os.getenv("OKX_REST_BASE", "https://eea.okx.com").rstrip("/")
OKX_WS_URL = os.getenv("OKX_WS_URL", "wss://wseea.okx.com/ws/v5/public")
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "30"))
MIN_TRADES = int(os.getenv("MIN_TRADES_10S", "12"))
PREPUMP_SCORE = float(os.getenv("PREPUMP_SCORE", "65"))
BREAKOUT_SCORE = float(os.getenv("BREAKOUT_SCORE", "80"))
COOLDOWN = int(os.getenv("ALERT_COOLDOWN_SECONDS", "600"))
MIN_VOLUME_10S = float(os.getenv("MIN_VOLUME_10S_USDT", "15000"))
MIN_BUY_RATIO = float(os.getenv("MIN_BUY_AGGRESSOR_PCT", "58")) / 100.0
MIN_CROSS_CONFIRMATIONS = int(os.getenv("MIN_CROSS_EXCHANGE_CONFIRMATIONS", "1"))
BINGX_GATE_ENABLED = os.getenv("BINGX_GATE_ENABLED", "true").lower() in ("1", "true", "yes", "on")
BINGX_MIN_BOOK_IMBALANCE = float(os.getenv("BINGX_MIN_BOOK_IMBALANCE", "0.56"))
BINGX_MIN_BUY_RATIO = float(os.getenv("BINGX_MIN_BUY_AGGRESSOR_PCT", "54")) / 100.0
BINGX_MAX_SPREAD_PCT = float(os.getenv("BINGX_MAX_SPREAD_PCT", "0.20"))
BINGX_MIN_VOLUME_10S = float(os.getenv("BINGX_MIN_VOLUME_10S_USDT", "5000"))
BINGX_MAX_BOOK_AGE = float(os.getenv("BINGX_MAX_BOOK_AGE_SECONDS", "5"))
BINGX_MIN_PERSISTENCE = float(os.getenv("BINGX_MIN_BOOK_PERSISTENCE", "0.70"))
BINGX_MIN_TRADES = int(os.getenv("BINGX_MIN_TRADES_10S", "6"))
BINGX_DEPTH_TOPIC = os.getenv("BINGX_DEPTH_TOPIC", "depth20").strip()
UNIVERSE_RETRY = int(os.getenv("UNIVERSE_RETRY_SECONDS", "30"))
TELEGRAM_STARTUP = os.getenv("TELEGRAM_STARTUP_MESSAGE", "true").lower() in ("1", "true", "yes", "on")
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8080"))

# Keep the event loop responsive; these are public market-data endpoints only.
HTTP_TIMEOUT = aiohttp.ClientTimeout(total=15, connect=5)

# Techo teórico del score con la fórmula de evaluate() (todos los componentes saturados).
# Un umbral por encima de este valor no puede dispararse nunca.
SCORE_CEILING = 87.3

# ------------------------------- estado de diagnóstico -----------------------
started_at = time.time()
trade_counts: dict[str, int] = defaultdict(int)
book_counts: dict[str, int] = defaultdict(int)
funnel: dict[str, int] = defaultdict(int)
rejects: deque = deque(maxlen=80)
last_reject_log: dict[tuple, float] = {}
discovery_errors: dict[str, str] = {}
best_seen: dict[str, Any] = {"score": 0.0, "venue": None, "base": None, "at": None}
telegram_state: dict[str, Any] = {"startup_ok": None, "sent": 0, "failed": 0}
_sampled: dict[str, int] = defaultdict(int)


def sample_once(key: str, raw: Any) -> None:
    # Registra las 2 primeras muestras crudas de cada tipo de mensaje: sirve para ver el formato real.
    if _sampled[key] >= 2:
        return
    _sampled[key] += 1
    text = raw if isinstance(raw, str) else repr(raw)
    log.info("MUESTRA %s: %s", key, text[:350])

@dataclass
class Trade:
    ts: float
    price: float
    quote_value: float
    buy_aggressor: bool

@dataclass
class VenueState:
    exchange: str
    symbol: str
    base: str
    trades: deque = field(default_factory=deque)
    bid: float = 0.0
    ask: float = 0.0
    last_price: float = 0.0
    last_event: float = 0.0
    last_alert: float = 0.0
    score: float = 0.0
    metrics: dict = field(default_factory=dict)
    depth_imbalance: float = 0.0
    book_updated: float = 0.0
    depth_history: deque = field(default_factory=lambda: deque(maxlen=20))

    def add_trade(self, trade: Trade) -> None:
        self.trades.append(trade)
        trade_counts[self.exchange] += 1
        self.last_price = trade.price
        self.last_event = trade.ts
        cutoff = trade.ts - max(WINDOW_SECONDS, 60)
        while self.trades and self.trades[0].ts < cutoff:
            self.trades.popleft()

states: dict[tuple[str, str], VenueState] = {}
symbol_maps: dict[str, dict[str, str]] = {"binance": {}, "bybit": {}, "okx": {}}
okx_contract_values: dict[str, tuple[float, str]] = {}
universes: dict[str, list[str]] = {}
signals: deque = deque(maxlen=300)
alert_queue: asyncio.PriorityQueue = asyncio.PriorityQueue(maxsize=500)
sequence = 0
last_base_alert: dict[str, float] = {}
http_session: aiohttp.ClientSession | None = None


_PREFIX_RE = re.compile(r"^(1000000|100000|10000|1000)(?=[A-Z])")


def canonical_base(exchange: str, symbol: str) -> str:
    # Quita el prefijo 1000x para que 1000PEPE (Binance/Bybit/BingX) y PEPE (OKX) casen entre sí.
    if exchange == "okx":
        base = symbol.replace("-USDT-SWAP", "").replace("-", "")
    else:
        base = symbol.replace("-USDT", "").replace("USDT", "")
    return _PREFIX_RE.sub("", base)


def as_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default

async def get_json(url: str, params: dict | None = None) -> Any:
    assert http_session is not None
    async with http_session.get(url, params=params) as response:
        response.raise_for_status()
        return await response.json()

# ------------------------------- instrument discovery ------------------------
async def discover_binance() -> list[str]:
    info, tickers = await asyncio.gather(
        get_json("https://fapi.binance.com/fapi/v1/exchangeInfo"),
        get_json("https://fapi.binance.com/fapi/v1/ticker/24hr"),
    )
    turnover = {x["symbol"]: as_float(x.get("quoteVolume")) for x in tickers}
    valid = [s["symbol"] for s in info["symbols"]
             if s.get("status") == "TRADING" and s.get("contractType") == "PERPETUAL"
             and s.get("quoteAsset") == QUOTE and s.get("symbol", "").endswith(QUOTE)]
    valid = [s for s in valid if turnover.get(s, 0) >= MIN_24H_TURNOVER]
    return sorted(valid, key=lambda s: turnover.get(s, 0), reverse=True)[:MAX_SYMBOLS]

async def discover_bybit() -> list[str]:
    tick = await get_json("https://api.bybit.com/v5/market/tickers", {"category": "linear"})
    turnover = {x["symbol"]: as_float(x.get("turnover24h")) for x in tick.get("result", {}).get("list", [])}
    instruments: list[dict] = []
    cursor = None
    for _ in range(10):
        params = {"category": "linear", "limit": 1000}
        if cursor:
            params["cursor"] = cursor
        data = await get_json("https://api.bybit.com/v5/market/instruments-info", params)
        result = data.get("result", {})
        instruments.extend(result.get("list", []))
        cursor = result.get("nextPageCursor")
        if not cursor:
            break
    valid = [x["symbol"] for x in instruments if x.get("status") == "Trading"
             and x.get("settleCoin") == QUOTE and x.get("contractType") == "LinearPerpetual"]
    valid = [s for s in valid if turnover.get(s, 0) >= MIN_24H_TURNOVER]
    return sorted(valid, key=lambda s: turnover.get(s, 0), reverse=True)[:MAX_SYMBOLS]

async def discover_okx() -> list[str]:
    inst, tick = await asyncio.gather(
        get_json(f"{OKX_REST_BASE}/api/v5/public/instruments", {"instType": "SWAP"}),
        get_json(f"{OKX_REST_BASE}/api/v5/market/tickers", {"instType": "SWAP"}),
    )
    turnover = {x["instId"]: as_float(x.get("volCcy24h")) * as_float(x.get("last"))
                for x in tick.get("data", [])}
    valid = [x["instId"] for x in inst.get("data", []) if x.get("state") == "live"
             and x.get("settleCcy") == QUOTE and x.get("ctType") == "linear"]
    for item in inst.get("data", []):
        if item.get("instId") in valid:
            okx_contract_values[item["instId"]] = (as_float(item.get("ctVal"), 1.0), item.get("ctValCcy", ""))
    valid = [s for s in valid if turnover.get(s, 0) >= MIN_24H_TURNOVER]
    return sorted(valid, key=lambda s: turnover.get(s, 0), reverse=True)[:MAX_SYMBOLS]

async def discover_bingx() -> list[str]:
    """Discover active BingX USDT perpetual contracts using public market data."""
    contracts, tickers = await asyncio.gather(
        get_json("https://open-api.bingx.com/openApi/swap/v2/quote/contracts"),
        get_json("https://open-api.bingx.com/openApi/swap/v2/quote/ticker"),
    )
    ticker_rows = tickers.get("data", [])
    if isinstance(ticker_rows, dict):
        ticker_rows = [ticker_rows]
    turnover = {x.get("symbol"): as_float(x.get("quoteVolume")) for x in ticker_rows}
    valid = []
    for item in contracts.get("data", []):
        symbol = item.get("symbol", "")
        if (symbol.endswith("-" + QUOTE) and int(as_float(item.get("status"))) == 1
                and str(item.get("apiStateOpen", "true")).lower() == "true"
                and turnover.get(symbol, 0.0) >= MIN_24H_TURNOVER):
            valid.append(symbol)
    return sorted(valid, key=lambda x: turnover.get(x, 0.0), reverse=True)[:MAX_SYMBOLS]

async def refresh_universes() -> None:
    discoverers = {"binance": discover_binance, "bybit": discover_bybit, "okx": discover_okx, "bingx": discover_bingx}
    pending = list(EXCHANGES)
    last_full = 0.0
    while True:
        now = time.time()
        if now - last_full >= UNIVERSE_REFRESH:
            targets, last_full = list(EXCHANGES), now
        else:
            targets = pending
        pending = []
        for exchange in targets:
            discover = discoverers.get(exchange)
            if discover is None:
                discovery_errors[exchange] = "exchange desconocido en la variable EXCHANGES"
                log.error("Exchange desconocido en EXCHANGES: %s", exchange)
                continue
            try:
                symbols = await discover()
                universes[exchange] = symbols
                symbol_maps[exchange] = {s: canonical_base(exchange, s) for s in symbols}
                for symbol in symbols:
                    key = (exchange, symbol)
                    states.setdefault(key, VenueState(exchange, symbol, symbol_maps[exchange][symbol]))
                discovery_errors.pop(exchange, None)
                log.info("Universo %s: %d contratos", exchange, len(symbols))
            except aiohttp.ClientResponseError as exc:
                pending.append(exchange)
                hint = " (bloqueo por IP/región del exchange)" if exc.status in (403, 451) else ""
                discovery_errors[exchange] = f"HTTP {exc.status}{hint}"
                log.error("Universo %s no disponible: HTTP %s%s", exchange, exc.status, hint)
            except Exception as exc:
                pending.append(exchange)
                discovery_errors[exchange] = f"{type(exc).__name__}: {exc}"[:200]
                log.exception("No se pudo actualizar universo %s", exchange)
        # Si algo falló se reintenta solo lo fallido en UNIVERSE_RETRY s, sin esperar 15 min.
        wait = UNIVERSE_RETRY if pending else max(1.0, last_full + UNIVERSE_REFRESH - time.time())
        await asyncio.sleep(min(wait, UNIVERSE_REFRESH))

# ------------------------------- scoring engine ------------------------------
def _sum_window(trades: list[Trade], start: float, end: float) -> tuple[float, float, int]:
    selected = [t for t in trades if start <= t.ts <= end]
    total = sum(t.quote_value for t in selected)
    buys = sum(t.quote_value for t in selected if t.buy_aggressor)
    return total, buys, len(selected)

def evaluate(state: VenueState, now: float, min_trades: int | None = None) -> tuple[float, dict]:
    min_trades = MIN_TRADES if min_trades is None else min_trades
    ts = list(state.trades)
    if len(ts) < min_trades:
        return 0.0, {}
    v10, b10, n10 = _sum_window(ts, now - 10, now)
    vprev, bprev, nprev = _sum_window(ts, now - 20, now - 10)
    v30, b30, n30 = _sum_window(ts, now - 30, now)
    if v10 <= 0 or n10 < min_trades:
        return 0.0, {}

    buy_ratio = b10 / v10
    delta_ratio = (2 * b10 - v10) / v10
    vol_accel = v10 / max(vprev, 1.0)
    trade_accel = n10 / max(nprev, 1)
    first_price = next((t.price for t in reversed(ts) if t.ts <= now - 10), ts[0].price)
    price_change = (state.last_price / first_price - 1) if first_price else 0.0
    spread = ((state.ask - state.bid) / ((state.ask + state.bid) / 2)) if state.bid > 0 and state.ask >= state.bid else None

    # Score is a heuristic rank, NOT a calibrated probability.
    vol_pts = min(20.0, max(0.0, (vol_accel - 1.0) * 8.0))
    delta_pts = min(20.0, max(0.0, (buy_ratio - 0.50) * 40.0))
    trades_pts = min(10.0, max(0.0, (trade_accel - 1.0) * 4.0))
    # Balanced mode rewards quiet accumulation and early positive drift; penalizes chasing.
    if -0.0025 <= price_change <= 0.006:
        price_pts = 10.0 if price_change >= -0.001 else 7.0
    elif price_change > 0.006:
        price_pts = max(0.0, 10.0 - (price_change - 0.006) * 900)
    else:
        price_pts = max(0.0, 7.0 + price_change * 1500)
    momentum_pts = min(10.0, max(0.0, (price_change + 0.001) * 1000))
    spread_pts = 5.0 if spread is not None and spread <= 0.0015 else (2.0 if spread is not None and spread <= 0.003 else 0.0)

    # Cross-exchange confirmation: count other venues with positive trade delta / buy pressure.
    all_peers = [s for (ex, _), s in states.items() if s.base == state.base and ex != state.exchange]
    peers_alive = sum(1 for s in all_peers if s.last_event >= now - 60)
    peers = [s for s in all_peers if s.last_event >= now - 5]
    peer_confirm = 0
    for peer in peers:
        p_trades = list(peer.trades)
        pv, pb, pn = _sum_window(p_trades, now - 10, now)
        if pv > 0 and pn >= 2 and pb / pv > 0.53:
            peer_confirm += 1
    cross_pts = min(15.0, peer_confirm * 7.5)

    score = min(100.0, vol_pts + delta_pts + trades_pts + price_pts + momentum_pts + spread_pts + cross_pts)
    metrics = {
        "score": round(score, 1), "volume_10s_usdt": round(v10, 2),
        "volume_acceleration": round(vol_accel, 2), "buy_aggressor_pct": round(buy_ratio * 100, 1),
        "delta_usdt": round(2 * b10 - v10, 2), "trades_10s": n10,
        "trade_acceleration": round(trade_accel, 2), "price_change_10s_pct": round(price_change * 100, 3),
        "spread_pct": round(spread * 100, 4) if spread is not None else None,
        "book_imbalance": round(state.depth_imbalance, 4) if state.book_updated else None,
        "book_age_seconds": round(max(0.0, now - state.book_updated), 3) if state.book_updated else None,
        "cross_exchange_confirmations": peer_confirm, "peers_alive": peers_alive,
        "venue": state.exchange, "symbol": state.symbol, "base": state.base,
        "price": state.last_price, "updated_at": now,
    }
    state.score, state.metrics = score, metrics
    return score, metrics

def bingx_quality_gate(base: str, now: float) -> tuple[bool, dict]:
    # Exige flujo BingX reciente + desequilibrio persistente del libro. Devuelve el motivo exacto del rechazo.
    if not BINGX_GATE_ENABLED:
        return True, {"bingx_gate": "disabled"}
    state = next((v for (ex, _), v in states.items() if ex == "bingx" and v.base == base), None)
    if state is None:
        return False, {"bingx_gate": "not_on_bingx"}
    if not state.book_updated or now - state.book_updated > BINGX_MAX_BOOK_AGE:
        return False, {"bingx_gate": "no_fresh_book"}
    score, metrics = evaluate(state, now, BINGX_MIN_TRADES)
    if not metrics:
        return False, {"bingx_gate": "bingx_few_trades"}
    history = [(ts, imb) for ts, imb in state.depth_history if now - ts <= 5.0]
    if len(history) < 4:
        return False, {"bingx_gate": "insufficient_book_history"}
    persistence = sum(1 for _, imb in history if imb >= BINGX_MIN_BOOK_IMBALANCE) / len(history)
    spread_pct = metrics.get("spread_pct")
    fails = []
    if metrics.get("buy_aggressor_pct", 0.0) < BINGX_MIN_BUY_RATIO * 100:
        fails.append("buy_ratio")
    if metrics.get("volume_10s_usdt", 0.0) < BINGX_MIN_VOLUME_10S:
        fails.append("volume")
    if state.depth_imbalance < BINGX_MIN_BOOK_IMBALANCE:
        fails.append("imbalance")
    if persistence < BINGX_MIN_PERSISTENCE:
        fails.append("persistence")
    if spread_pct is None or spread_pct > BINGX_MAX_SPREAD_PCT:
        fails.append("spread")
    passed = not fails
    return passed, {
        "bingx_gate": "pass" if passed else "reject:" + ",".join(fails),
        "bingx_book_imbalance": round(state.depth_imbalance, 4),
        "bingx_book_persistence": round(persistence, 3),
        "bingx_buy_aggressor_pct": metrics.get("buy_aggressor_pct"),
        "bingx_spread_pct": spread_pct,
        "bingx_volume_10s_usdt": metrics.get("volume_10s_usdt"),
    }


def _log_reject(state: VenueState, metrics: dict, reason: str, now: float) -> None:
    key = (state.exchange, state.symbol, reason)
    if now - last_reject_log.get(key, 0.0) < 15:
        return
    if len(last_reject_log) > 5000:
        last_reject_log.clear()
    last_reject_log[key] = now
    rejects.appendleft({
        "hora_utc": time.strftime("%H:%M:%S", time.gmtime(now)), "venue": state.exchange, "base": state.base,
        "score": metrics.get("score"), "motivo": reason, "vol_10s": metrics.get("volume_10s_usdt"),
        "compras_pct": metrics.get("buy_aggressor_pct"), "confirmaciones": metrics.get("cross_exchange_confirmations"),
        "venues_vivos": metrics.get("peers_alive"),
    })


def evaluation_pass(now: float) -> None:
    global sequence
    for state in list(states.values()):
        score, metrics = evaluate(state, now)
        if not metrics:
            continue
        funnel["evaluados"] += 1
        if score > best_seen["score"]:
            best_seen.update(score=score, venue=state.exchange, base=state.base, at=now)
        if now - state.last_alert < COOLDOWN:
            continue
        if score >= BREAKOUT_SCORE:
            tier, priority = "BREAKOUT", 0
        elif score >= PREPUMP_SCORE:
            tier, priority = "PRE-PUMP", 1
        else:
            continue
        funnel["score_ok"] += 1
        # Si solo hay un exchange vivo para este activo no se puede exigir confirmación cruzada.
        need = min(MIN_CROSS_CONFIRMATIONS, metrics["peers_alive"])
        if metrics["volume_10s_usdt"] < MIN_VOLUME_10S or metrics["trades_10s"] < MIN_TRADES:
            reason = "volumen_o_trades"
        elif metrics["buy_aggressor_pct"] < MIN_BUY_RATIO * 100:
            reason = "compras_agresoras"
        elif metrics["cross_exchange_confirmations"] < need:
            reason = "confirmacion_cruzada"
        elif now - last_base_alert.get(state.base, 0.0) < COOLDOWN:
            reason = "cooldown_base"
        else:
            reason = None
        if reason:
            funnel["rechazo_" + reason] += 1
            _log_reject(state, metrics, reason, now)
            continue
        gate_ok, gate_metrics = bingx_quality_gate(state.base, now)
        if not gate_ok:
            gate_reason = gate_metrics["bingx_gate"]
            funnel["rechazo_bingx_" + gate_reason.split(":")[0]] += 1
            if gate_reason.startswith("reject:"):
                for fail in gate_reason[7:].split(","):
                    funnel["bingx_falla_" + fail] += 1
            _log_reject(state, metrics, "bingx:" + gate_reason, now)
            continue
        state.last_alert = now
        last_base_alert[state.base] = now
        sequence += 1
        funnel["senales"] += 1
        signal = {**metrics, **gate_metrics, "tier": tier, "id": sequence, "created_at": now, "cross_required": need}
        signals.appendleft(signal)
        try:
            alert_queue.put_nowait((priority, sequence, signal))
        except asyncio.QueueFull:
            log.warning("Cola de alertas llena; se descarta señal %s", state.symbol)


async def evaluate_loop() -> None:
    while True:
        try:
            evaluation_pass(time.time())
        except Exception:
            log.exception("Error en evaluation_pass; el bucle continúa")
        await asyncio.sleep(0.25)

# ------------------------------- normalized market streams -------------------
async def handle_binance(msg: dict) -> None:
    data = msg.get("data", msg)
    symbol = data.get("s")
    if not symbol:
        return
    state = states.get(("binance", symbol))
    if state is None:
        return
    event = data.get("e")
    if event == "aggTrade":
        price, qty = as_float(data.get("p")), as_float(data.get("q"))
        # Binance m=true means buyer is maker, therefore seller is taker.
        state.add_trade(Trade(as_float(data.get("T"), time.time() * 1000) / 1000,
                              price, price * qty, not bool(data.get("m"))))
    elif "b" in data and "a" in data and ("u" in data or "E" in data):
        state.bid, state.ask = as_float(data.get("b")), as_float(data.get("a"))

async def run_all(*coros) -> None:
    # Ejecuta varias corrutinas a la vez; si una termina o falla, cancela las demás y propaga el error.
    tasks = [asyncio.create_task(c) for c in coros]
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    for t in pending:
        t.cancel()
    await asyncio.gather(*pending, return_exceptions=True)
    for t in done:
        t.result()


async def _binance_conn(kind: str, streams: list[str]) -> None:
    # Desde 2026-03-06 Binance sirve aggTrade en /market y bookTicker en /public: no se pueden mezclar.
    url = f"wss://fstream.binance.com/{kind}/stream"
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**23) as ws:
        for i in range(0, len(streams), 100):
            await ws.send(json.dumps({"method": "SUBSCRIBE", "params": streams[i:i + 100], "id": i + 1}))
            await asyncio.sleep(0.25)
        async for raw in ws:
            sample_once(f"binance/{kind}", raw)
            try:
                msg = json.loads(raw)
                if isinstance(msg, dict) and "error" in msg:
                    log.warning("Binance (%s) rechazó una suscripción: %s", kind, str(raw)[:300])
                    continue
                await handle_binance(msg)
            except Exception:
                log.debug("Evento Binance inválido", exc_info=True)


async def binance_worker(symbols: list[str]) -> None:
    low = [s.lower() for s in symbols]
    await run_all(
        _binance_conn("market", [f"{s}@aggTrade" for s in low]),
        _binance_conn("public", [f"{s}@bookTicker" for s in low]),
    )

async def bybit_worker(symbols: list[str]) -> None:
    url = "wss://stream.bybit.com/v5/public/linear"
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**23) as ws:
        topics = []
        for s in symbols:
            topics.extend([f"publicTrade.{s}", f"tickers.{s}"])
        for i in range(0, len(topics), 10):
            await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i+10]}))
            await asyncio.sleep(0.12)
        async for raw in ws:
            sample_once("bybit", raw)
            try:
                msg = json.loads(raw)
                if msg.get("success") is False:
                    log.warning("Bybit rechazó una suscripción: %s", str(raw)[:300])
                topic = msg.get("topic", "")
                parts = topic.split(".")
                if len(parts) != 2:
                    continue
                kind, symbol = parts
                state = states.get(("bybit", symbol))
                if state is None:
                    continue
                data = msg.get("data", [])
                if kind == "publicTrade":
                    for t in data:
                        price, qty = as_float(t.get("p")), as_float(t.get("v"))
                        state.add_trade(Trade(as_float(t.get("T"), time.time()) / 1000,
                                              price, price * qty, t.get("S") == "Buy"))
                elif kind == "tickers" and isinstance(data, dict):
                    # tickers de Bybit envía deltas: solo actualizar si el campo viene en el mensaje
                    bid, ask = as_float(data.get("bid1Price")), as_float(data.get("ask1Price"))
                    if bid > 0:
                        state.bid = bid
                    if ask > 0:
                        state.ask = ask
            except Exception:
                log.debug("Evento Bybit inválido", exc_info=True)

async def okx_worker(symbols: list[str]) -> None:
    url = OKX_WS_URL
    async with websockets.connect(url, ping_interval=None, max_size=2**23) as ws:
        args = []
        for s in symbols:
            args.extend([{"channel": "trades", "instId": s}, {"channel": "tickers", "instId": s}])
        for i in range(0, len(args), 20):
            await ws.send(json.dumps({"op": "subscribe", "args": args[i:i+20]}))
            await asyncio.sleep(0.12)
        async def heartbeat():
            while True:
                await asyncio.sleep(20)
                await ws.send("ping")
        hb = asyncio.create_task(heartbeat())
        try:
            async for raw in ws:
                if raw == "pong":
                    continue
                sample_once("okx", raw)
                try:
                    msg = json.loads(raw)
                    if msg.get("event") == "error":
                        log.warning("OKX rechazó una suscripción: %s", str(raw)[:300])
                        continue
                    arg = msg.get("arg", {})
                    channel, symbol = arg.get("channel"), arg.get("instId")
                    state = states.get(("okx", symbol))
                    if state is None:
                        continue
                    for t in msg.get("data", []):
                        if channel == "trades":
                            price, contracts = as_float(t.get("px")), as_float(t.get("sz"))
                            # Linear USDT swap notional: contracts * ctVal (base units) * price.
                            ct_val, ct_ccy = okx_contract_values.get(symbol, (1.0, ""))
                            notional = contracts * ct_val * price if ct_ccy and ct_ccy != QUOTE else contracts * ct_val
                            state.add_trade(Trade(as_float(t.get("ts"), time.time() * 1000) / 1000,
                                                  price, notional, t.get("side") == "buy"))
                        elif channel == "tickers":
                            state.bid, state.ask = as_float(t.get("bidPx")), as_float(t.get("askPx"))
                except Exception:
                    log.debug("Evento OKX inválido", exc_info=True)
        finally:
            hb.cancel()

def handle_bingx(msg: dict, now: float) -> None:
    data_type = msg.get("dataType") or ""
    data = msg.get("data")
    if not data_type or data is None:
        if msg.get("code") not in (None, 0, "0"):
            log.warning("BingX rechazó una suscripción: %s", str(msg)[:300])
        return
    if data_type.endswith("@trade"):
        # En swaps BingX envía "data" como LISTA de trades (formato documentado por ccxt); se aceptan lista y dict.
        rows = data if isinstance(data, list) else [data]
        default_symbol = data_type.split("@")[0]
        for t in rows:
            if not isinstance(t, dict):
                continue
            state = states.get(("bingx", t.get("s") or default_symbol))
            if state is None:
                continue
            price, qty = as_float(t.get("p")), as_float(t.get("q"))
            if price > 0 and qty > 0:
                buyer_is_maker = t.get("m") in (True, "true", "True", 1, "1")
                state.add_trade(Trade(as_float(t.get("T"), now * 1000) / 1000, price, price * qty, not buyer_is_maker))
    elif "@depth" in data_type:
        if isinstance(data, list):
            data = data[0] if data and isinstance(data[0], dict) else {}
        if not isinstance(data, dict):
            return
        state = states.get(("bingx", data.get("s") or data_type.split("@")[0]))
        if state is None:
            return
        # Se ordenan los niveles: bids de mayor a menor, asks de menor a mayor (no se asume el orden del servidor).
        bids = sorted(((as_float(l[0]), as_float(l[1])) for l in data.get("bids", []) if len(l) >= 2), key=lambda x: -x[0])[:10]
        asks = sorted(((as_float(l[0]), as_float(l[1])) for l in data.get("asks", []) if len(l) >= 2), key=lambda x: x[0])[:10]
        bid_notional = sum(p * q for p, q in bids)
        ask_notional = sum(p * q for p, q in asks)
        total = bid_notional + ask_notional
        if total > 0 and bids and asks and bids[0][0] > 0 and asks[0][0] > 0:
            state.depth_imbalance = bid_notional / total
            state.bid, state.ask = bids[0][0], asks[0][0]
            state.book_updated = now
            state.depth_history.append((now, state.depth_imbalance))
            book_counts["bingx"] += 1


async def bingx_worker(symbols: list[str]) -> None:
    # BingX public USDT-M perpetual stream: trades + depth snapshots.
    url = "wss://open-api-swap.bingx.com/swap-market"
    async with websockets.connect(url, ping_interval=None, max_size=2**23, compression=None) as ws:
        topics = []
        for symbol in symbols:
            topics.append(f"{symbol}@trade")
            topics.append(f"{symbol}@{BINGX_DEPTH_TOPIC}")
        for i, topic in enumerate(topics):
            await ws.send(json.dumps({"id": f"pp-{i}", "reqType": "sub", "dataType": topic}))
            if i % 20 == 19:
                await asyncio.sleep(0.05)

        async for raw in ws:
            try:
                if isinstance(raw, bytes):
                    raw = gzip.decompress(raw).decode("utf-8")
                if raw in ("Ping", "ping", "PING"):
                    await ws.send("Pong")
                    continue
                msg = json.loads(raw)
                if not isinstance(msg, dict):
                    continue
                dt = msg.get("dataType") or ""
                sample_once("bingx/" + (dt.split("@", 1)[1] if "@" in dt else "control"), raw)
                handle_bingx(msg, time.time())
            except Exception:
                log.debug("Evento BingX inválido", exc_info=True)

async def resilient_worker(exchange: str, worker, symbols: list[str]) -> None:
    delay = 2
    while True:
        try:
            await worker(symbols)
            delay = 2
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("WebSocket %s desconectado: %s; reintento en %ss", exchange, exc, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

async def market_supervisor() -> None:
    workers = {"binance": binance_worker, "bybit": bybit_worker, "okx": okx_worker, "bingx": bingx_worker}
    active: dict[str, asyncio.Task] = {}
    active_symbols: dict[str, frozenset] = {}
    while True:
        for exchange in EXCHANGES:
            symbols = tuple(universes.get(exchange, []))
            if not symbols:
                continue
            changed = active_symbols.get(exchange) != frozenset(symbols)
            if exchange not in active or active[exchange].done() or changed:
                old = active.get(exchange)
                if old and not old.done():
                    old.cancel()
                    await asyncio.gather(old, return_exceptions=True)
                active[exchange] = asyncio.create_task(resilient_worker(exchange, workers[exchange], list(symbols)))
                active_symbols[exchange] = frozenset(symbols)
        await asyncio.sleep(5)

# ------------------------------- notifications --------------------------------
def render_alert(s: dict) -> str:
    return (f"{'⚡' if s['tier'] == 'PRE-PUMP' else '🚀'} {s['tier']} | {s['base']}USDT\n"
            f"Exchange: {s['venue'].upper()} | Score: {s['score']}/100\n"
            f"Precio: {s['price']:.8g}\n"
            f"Volumen 10s: {s['volume_10s_usdt']:,.0f} USDT (proxy)\n"
            f"Aceleración volumen: {s['volume_acceleration']}x | Compras agresivas: {s['buy_aggressor_pct']}%\n"
            f"Delta: {s['delta_usdt']:,.0f} | Cambio 10s: {s['price_change_10s_pct']:+.3f}%\n"
            f"Confirmaciones externas: {s['cross_exchange_confirmations']}\n"
            f"BingX libro: {(s.get('bingx_book_imbalance') or 0):.2f} | persistencia: {(s.get('bingx_book_persistence') or 0):.0%}\n"
            f"Spread BingX: {(s.get('bingx_spread_pct') or 0):.3f}%\n"
            f"Filtro BPLC: {s.get('bingx_gate', 'n/a')}\n"
            f"Datos informativos; no es una predicción ni una orden.")

async def send_telegram(text: str) -> bool:
    # No se usa raise_for_status: su mensaje de error incluye la URL con el token del bot y acabaría en los logs.
    assert http_session is not None
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    for attempt in range(4):
        try:
            async with http_session.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": text,
                                                    "disable_web_page_preview": True}) as response:
                payload = await response.json(content_type=None)
                if response.status == 429:
                    await asyncio.sleep(float(payload.get("parameters", {}).get("retry_after", 3)) + 0.5)
                    continue
                if response.status == 200:
                    return True
                description = payload.get("description") if isinstance(payload, dict) else None
                log.error("Telegram rechazó el mensaje (HTTP %s): %s", response.status, description)
                telegram_state["last_error"] = f"HTTP {response.status}: {description}"
                if response.status in (400, 401, 403, 404):
                    return False
        except Exception as exc:
            log.error("Telegram: fallo de red/respuesta intento %d (%s)", attempt + 1, type(exc).__name__)
        await asyncio.sleep(1.5 * (attempt + 1))
    return False


async def telegram_worker() -> None:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        log.warning("Telegram sin configurar: completa TELEGRAM_TOKEN y TELEGRAM_CHAT_ID")
        return
    if TELEGRAM_STARTUP:
        ok = await send_telegram("✅ PRE-PUMP ENGINE V3 iniciado. Si ves este mensaje, Telegram está bien configurado.")
        telegram_state["startup_ok"] = ok
        log.info("Prueba de arranque de Telegram: %s", "OK" if ok else "FALLÓ (revisa TELEGRAM_TOKEN y TELEGRAM_CHAT_ID)")
    last_send = 0.0
    while True:
        _priority, _seq, signal = await alert_queue.get()
        wait = 1.05 - (time.monotonic() - last_send)
        if wait > 0:
            await asyncio.sleep(wait)
        if await send_telegram(render_alert(signal)):
            last_send = time.monotonic()
            telegram_state["sent"] += 1
        else:
            telegram_state["failed"] += 1
        alert_queue.task_done()


async def supervise(name: str, factory) -> None:
    # Reinicia una tarea de fondo si lanza una excepción (antes moría en silencio y /health seguía en "ok").
    while True:
        try:
            await factory()
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("La tarea %s falló; se reinicia en 3 s", name)
            await asyncio.sleep(3)


async def heartbeat() -> None:
    prev_trades, prev_funnel = dict(trade_counts), dict(funnel)
    while True:
        await asyncio.sleep(60)
        now = time.time()
        d_trades = {ex: trade_counts.get(ex, 0) - prev_trades.get(ex, 0) for ex in EXCHANGES}
        d_funnel = {k: v - prev_funnel.get(k, 0) for k, v in funnel.items() if v - prev_funnel.get(k, 0)}
        prev_trades, prev_funnel = dict(trade_counts), dict(funnel)
        fresh = sum(1 for (ex, _), st in states.items() if ex == "bingx" and st.book_updated and now - st.book_updated <= BINGX_MAX_BOOK_AGE)
        top = sorted((st for st in states.values() if st.metrics and now - st.metrics.get("updated_at", 0) < 5),
                     key=lambda st: st.score, reverse=True)[:3]
        top_txt = [f"{st.exchange}:{st.base}={st.score:.0f}" for st in top]
        log.info("HEARTBEAT trades/min=%s | libros BingX frescos=%d | universos=%s | embudo 60s=%s | top ahora=%s",
                 d_trades, fresh, {ex: len(universes.get(ex, [])) for ex in EXCHANGES}, d_funnel, top_txt)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global http_session
    http_session = aiohttp.ClientSession(timeout=HTTP_TIMEOUT, headers={"User-Agent": "PrePumpEngineV3/3.1"})
    for warning in config_warnings():
        log.warning("CONFIG: %s", warning)
    factories = (("universos", refresh_universes), ("mercado", market_supervisor), ("evaluacion", evaluate_loop),
                 ("telegram", telegram_worker), ("heartbeat", heartbeat))
    tasks = [asyncio.create_task(supervise(name, factory)) for name, factory in factories]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if http_session:
            await http_session.close()


def config_warnings() -> list[str]:
    out: list[str] = []
    if BREAKOUT_SCORE > SCORE_CEILING:
        out.append(f"BREAKOUT_SCORE={BREAKOUT_SCORE:g} supera el techo teórico del score ({SCORE_CEILING}): BREAKOUT no puede dispararse nunca")
    if PREPUMP_SCORE > SCORE_CEILING:
        out.append(f"PREPUMP_SCORE={PREPUMP_SCORE:g} supera el techo teórico del score ({SCORE_CEILING}): no habrá señales")
    if BINGX_GATE_ENABLED and "bingx" not in EXCHANGES:
        out.append("BINGX_GATE_ENABLED=true pero 'bingx' no está en EXCHANGES: el filtro rechazará el 100% de las señales")
    for ex, err in discovery_errors.items():
        out.append(f"universo {ex}: {err}")
    if not (TELEGRAM_TOKEN and TELEGRAM_CHAT_ID):
        out.append("Telegram sin configurar")
    return out


# -------------------------------- dashboard -----------------------------------
app = FastAPI(title="PRE-PUMP ENGINE V3", docs_url=None, redoc_url=None, lifespan=lifespan)

@app.get("/health")
async def health():
    # Railway health check: process is alive; exchange connectivity is reported separately.
    return {"status": "ok", "service": "pre-pump-engine-v3"}

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return HTMLResponse(DASHBOARD_HTML)

@app.get("/api/signals")
async def api_signals():
    return list(signals)[:100]

def exchange_health(now: float) -> dict:
    out = {}
    for ex in EXCHANGES:
        live = sum(1 for (e, _), st in states.items() if e == ex and st.last_event >= now - 60)
        out[ex] = {"contratos": len(universes.get(ex, [])), "con_trades_ultimo_min": live,
                   "trades_totales": trade_counts.get(ex, 0), "error_universo": discovery_errors.get(ex)}
    out.get("bingx", {}).update({"libros_frescos": sum(1 for (e, _), st in states.items()
                                                      if e == "bingx" and st.book_updated and now - st.book_updated <= BINGX_MAX_BOOK_AGE),
                                 "mensajes_libro": book_counts.get("bingx", 0)})
    return out


@app.get("/api/status")
async def api_status():
    now = time.time()
    return {"status": "running", "uptime_seconds": round(now - started_at),
            "exchanges": {e: len(universes.get(e, [])) for e in EXCHANGES},
            "exchange_health": exchange_health(now),
            "tracked_symbols": len(states), "signals_in_memory": len(signals),
            "telegram_configured": bool(TELEGRAM_TOKEN and TELEGRAM_CHAT_ID),
            "telegram": telegram_state,
            "alert_queue_size": alert_queue.qsize(),
            "universe_refresh_seconds": UNIVERSE_REFRESH,
            "score_ceiling": SCORE_CEILING, "config_warnings": config_warnings(),
            "filters": {"prepump_score": PREPUMP_SCORE, "breakout_score": BREAKOUT_SCORE,
                        "min_trades_10s": MIN_TRADES, "min_volume_10s_usdt": MIN_VOLUME_10S,
                        "min_buy_aggressor_pct": round(MIN_BUY_RATIO * 100, 1),
                        "min_cross_exchange_confirmations": MIN_CROSS_CONFIRMATIONS,
                        "alert_cooldown_seconds": COOLDOWN,
                        "bingx_gate_enabled": BINGX_GATE_ENABLED,
                        "bingx_min_book_imbalance": BINGX_MIN_BOOK_IMBALANCE,
                        "bingx_min_buy_aggressor_pct": round(BINGX_MIN_BUY_RATIO * 100, 1),
                        "bingx_min_trades_10s": BINGX_MIN_TRADES,
                        "bingx_max_book_age_seconds": BINGX_MAX_BOOK_AGE,
                        "bingx_max_spread_pct": BINGX_MAX_SPREAD_PCT,
                        "bingx_min_book_persistence": BINGX_MIN_PERSISTENCE}}


@app.get("/api/debug")
async def api_debug():
    # Embudo de filtros desde el arranque (cada contador = ticks de 0,25 s), mejores scores actuales y rechazos recientes.
    now = time.time()
    top = sorted((st for st in states.values() if st.metrics and now - st.metrics.get("updated_at", 0) < 5),
                 key=lambda st: st.score, reverse=True)[:15]
    return {"uptime_seconds": round(now - started_at), "score_ceiling": SCORE_CEILING,
            "mejor_score_visto": best_seen, "embudo": dict(sorted(funnel.items())),
            "top_ahora": [{k: st.metrics.get(k) for k in ("venue", "base", "score", "volume_10s_usdt", "buy_aggressor_pct",
                                                           "volume_acceleration", "cross_exchange_confirmations", "peers_alive",
                                                           "price_change_10s_pct", "spread_pct")} for st in top],
            "rechazos_recientes": list(rejects), "exchange_health": exchange_health(now)}


DASHBOARD_HTML = r'''<!doctype html>
<html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>PRE-PUMP ENGINE V3</title><style>
:root{color-scheme:dark;font-family:Inter,system-ui,Arial;background:#0b1020;color:#e5e7eb}body{margin:0;padding:24px}header{display:flex;gap:16px;align-items:center;justify-content:space-between;flex-wrap:wrap}.muted{color:#94a3b8}.pill{border:1px solid #334155;border-radius:20px;padding:7px 12px}.cards{display:flex;gap:12px;flex-wrap:wrap;margin:20px 0}.card{background:#121a2d;border:1px solid #26334c;border-radius:12px;padding:14px;min-width:145px}.card strong{display:block;font-size:24px;margin-top:5px}button{background:#1d4ed8;color:white;border:0;border-radius:8px;padding:10px 14px;cursor:pointer}table{width:100%;border-collapse:collapse;background:#121a2d;border-radius:12px;overflow:hidden}th,td{text-align:left;padding:12px;border-bottom:1px solid #26334c;font-size:14px}th{color:#94a3b8}.pre{color:#fbbf24}.break{color:#4ade80}.score{font-weight:700}.empty{text-align:center;padding:35px;color:#94a3b8}@media(max-width:700px){body{padding:12px}th,td{padding:8px 5px;font-size:12px}.hide{display:none}}
</style></head><body><header><div><h1>⚡ PRE-PUMP ENGINE V3</h1><div class="muted">Futures · Binance · Bybit · OKX · BingX · BPLC liquidity gate</div></div><div><span class="pill" id="status">Conectando…</span> <button id="sound">Activar sonido</button></div></header>
<section class="cards"><div class="card">Exchanges activos<strong id="exchanges">—</strong></div><div class="card">Contratos vigilados<strong id="symbols">—</strong></div><div class="card">Alertas en memoria<strong id="count">—</strong></div><div class="card">Telegram<strong id="telegram">—</strong></div></section>
<h2>Últimas oportunidades</h2><table><thead><tr><th>Hora</th><th>Contrato</th><th>Exchange</th><th>Tipo</th><th>Score</th><th>Vol. 10s</th><th>Compras</th><th class="hide">Δ precio</th></tr></thead><tbody id="rows"><tr><td colspan="8" class="empty">Esperando datos…</td></tr></tbody></table>
<p class="muted">El sonido requiere pulsar «Activar sonido». El panel se actualiza cada segundo. BPLC: libro BingX persistente + flujo comprador. Score heurístico, no probabilidad.</p>
<script>
let soundOn=false,seen=new Set(),audioCtx=null;
document.getElementById('sound').onclick=()=>{audioCtx=new (window.AudioContext||window.webkitAudioContext)();audioCtx.resume();soundOn=true;document.getElementById('sound').textContent='Sonido activado'};
function beep(){if(!soundOn||!audioCtx)return;let o=audioCtx.createOscillator(),g=audioCtx.createGain();o.connect(g);g.connect(audioCtx.destination);o.frequency.value=880;g.gain.value=.07;o.start();o.stop(audioCtx.currentTime+.18)}
function esc(s){return String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function refresh(){try{let [sr,st]=await Promise.all([fetch('/api/signals'),fetch('/api/status')]);let data=await sr.json(),status=await st.json();document.getElementById('status').textContent='● ONLINE';document.getElementById('exchanges').textContent=Object.values(status.exchanges).filter(x=>x>0).length+'/4';document.getElementById('symbols').textContent=status.tracked_symbols;document.getElementById('count').textContent=status.signals_in_memory;document.getElementById('telegram').textContent=status.telegram_configured?'Configurado':'Pendiente';let fresh=data.filter(x=>!seen.has(x.id));fresh.forEach(x=>seen.add(x.id));if(fresh.length)beep();document.getElementById('rows').innerHTML=data.length?data.map(x=>`<tr><td>${new Date(x.created_at*1000).toLocaleTimeString()}</td><td><b>${esc(x.base)}USDT</b></td><td>${esc(x.venue.toUpperCase())}</td><td class="${x.tier==='PRE-PUMP'?'pre':'break'}">${esc(x.tier)}</td><td class="score">${x.score}</td><td>${Number(x.volume_10s_usdt).toLocaleString()}</td><td>${x.buy_aggressor_pct}%</td><td class="hide">${x.price_change_10s_pct}%</td></tr>`).join(''):'<tr><td colspan="8" class="empty">Sin señales todavía. Escaneando…</td></tr>'}catch(e){document.getElementById('status').textContent='● SIN CONEXIÓN'}}
refresh();setInterval(refresh,1000);
</script></body></html>'''

# -------------------------------- application ---------------------------------
# El arranque/parada de tareas vive en lifespan() (más arriba).

if __name__ == "__main__":
    uvicorn.run("app:app", host=HOST, port=PORT, reload=False, log_level="info")
