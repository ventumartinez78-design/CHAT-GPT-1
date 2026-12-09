"""PRE-PUMP ENGINE V3
Multi-exchange USDT perpetual-futures market scanner.
Public market data only. No order placement and no private API keys.
v3.1: outcome tracking (win rate), Binance /public+/market WS split, Bybit delta fix, stale-state cleanup.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import random
import re
import statistics
import time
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
SUPPORTED_EXCHANGES = ("binance", "bybit", "okx")
_requested_exchanges = [x.strip().lower() for x in os.getenv("EXCHANGES", "binance,bybit,okx").split(",") if x.strip()]
EXCHANGES = [x for x in dict.fromkeys(_requested_exchanges) if x in SUPPORTED_EXCHANGES] or list(SUPPORTED_EXCHANGES)
_ignored = [x for x in _requested_exchanges if x not in SUPPORTED_EXCHANGES]
if _ignored:
    log.warning("Exchanges no soportados ignorados en EXCHANGES: %s (soportados: %s)", ",".join(_ignored), ",".join(SUPPORTED_EXCHANGES))
MAX_SYMBOLS = int(os.getenv("MAX_SYMBOLS_PER_EXCHANGE", "120"))
UNIVERSE_REFRESH = int(os.getenv("UNIVERSE_REFRESH_SECONDS", "900"))
MIN_24H_TURNOVER = float(os.getenv("MIN_24H_TURNOVER_USDT", "1000000"))
OKX_REST_BASE = os.getenv("OKX_REST_BASE", "https://eea.okx.com").rstrip("/")
OKX_WS_URL = os.getenv("OKX_WS_URL", "wss://wseea.okx.com/ws/v5/public")
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "30"))
MIN_TRADES = int(os.getenv("MIN_TRADES_10S", "12"))
PREPUMP_SCORE = float(os.getenv("PREPUMP_SCORE", "75"))
BREAKOUT_SCORE = float(os.getenv("BREAKOUT_SCORE", "88"))
COOLDOWN = int(os.getenv("ALERT_COOLDOWN_SECONDS", "600"))
MIN_VOLUME_10S = float(os.getenv("MIN_VOLUME_10S_USDT", "15000"))
MIN_BUY_RATIO = float(os.getenv("MIN_BUY_AGGRESSOR_PCT", "58")) / 100.0
MIN_CROSS_CONFIRMATIONS = int(os.getenv("MIN_CROSS_EXCHANGE_CONFIRMATIONS", "1"))
TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "8080"))

# --- outcome tracking (v3.1): measures what happens AFTER each alert -------------------------------
DATA_DIR = os.getenv("DATA_DIR", "").strip()                    # e.g. /data (Railway Volume). Empty = memory only
ENTRY_DELAY = float(os.getenv("ENTRY_DELAY_SECONDS", "5"))      # simulated reaction time + order latency
SLIPPAGE_PCT = float(os.getenv("SLIPPAGE_PCT", "0.03"))         # per side, on top of taker fees
TP_PCT = float(os.getenv("TP_PCT", "1.0"))                      # bracket simulation: take profit
SL_PCT = float(os.getenv("SL_PCT", "0.6"))                      # bracket simulation: stop loss
HORIZONS = sorted({int(x) for x in os.getenv("TRACK_HORIZONS", "60,180,300,900").split(",") if x.strip()})
PRIMARY_H = int(os.getenv("PRIMARY_HORIZON_SECONDS", "300"))
if PRIMARY_H not in HORIZONS:
    PRIMARY_H = HORIZONS[-1]
SHADOW_SCORE = float(os.getenv("SHADOW_SCORE", "65"))           # 0 disables shadow (near-miss) tracking
SHADOW_COOLDOWN = int(os.getenv("SHADOW_COOLDOWN_SECONDS", "300"))
BASELINE_PER_HOUR = int(os.getenv("BASELINE_PER_HOUR", "30"))   # random long entries = control group; 0 disables
MAX_PENDING = int(os.getenv("MAX_PENDING_TRACKS", "3000"))
TAKER_FEE_PCT = {"binance": 0.05, "bybit": 0.055, "okx": 0.05}  # regular-tier taker fee, per side (in %)
MAX_POSSIBLE_SCORE = 87.3  # theoretical maximum of the current scoring formula (see /api/status)

# Keep the event loop responsive; these are public market-data endpoints only.
HTTP_TIMEOUT = aiohttp.ClientTimeout(total=15, connect=5)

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
    last_shadow: float = 0.0
    score: float = 0.0
    metrics: dict = field(default_factory=dict)

    def add_trade(self, trade: Trade) -> None:
        self.trades.append(trade)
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


_MULT_PREFIX = re.compile(r"^(?:1000000|100000|10000|1000|1M)(?=[A-Z])")


def canonical_base(exchange: str, symbol: str) -> str:
    if exchange == "okx":
        base = symbol.replace("-USDT-SWAP", "").replace("-", "")
    else:
        base = symbol[:-4] if symbol.endswith("USDT") else symbol
    # 1000PEPE (Binance/Bybit) and PEPE (OKX) are the same asset: without this, cross-exchange confirmation never matched.
    return _MULT_PREFIX.sub("", base)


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

async def refresh_universes() -> None:
    discoverers = {"binance": discover_binance, "bybit": discover_bybit, "okx": discover_okx}
    while True:
        for exchange in EXCHANGES:
            try:
                symbols = await discoverers[exchange]()
                universes[exchange] = symbols
                symbol_maps[exchange] = {s: canonical_base(exchange, s) for s in symbols}
                for symbol in symbols:
                    key = (exchange, symbol)
                    states.setdefault(key, VenueState(exchange, symbol, symbol_maps[exchange][symbol]))
                keep = {(exchange, s) for s in symbols}
                for key in [k for k in states if k[0] == exchange and k not in keep]:
                    states.pop(key, None)  # stale contracts were never removed (inflated the "vigilados" counter)
                log.info("Universo %s: %d contratos", exchange, len(symbols))
            except Exception:
                log.exception("No se pudo actualizar universo %s", exchange)
        await asyncio.sleep(UNIVERSE_REFRESH)

# ------------------------------- scoring engine ------------------------------
def _sum_window(trades: list[Trade], start: float, end: float) -> tuple[float, float, int]:
    selected = [t for t in trades if start <= t.ts <= end]
    total = sum(t.quote_value for t in selected)
    buys = sum(t.quote_value for t in selected if t.buy_aggressor)
    return total, buys, len(selected)

def evaluate(state: VenueState, now: float) -> tuple[float, dict]:
    ts = list(state.trades)
    if len(ts) < MIN_TRADES:
        return 0.0, {}
    v10, b10, n10 = _sum_window(ts, now - 10, now)
    vprev, bprev, nprev = _sum_window(ts, now - 20, now - 10)
    v30, b30, n30 = _sum_window(ts, now - 30, now)
    if v10 <= 0 or n10 < MIN_TRADES:
        return 0.0, {}

    buy_ratio = b10 / v10
    delta_ratio = (2 * b10 - v10) / v10
    vol_accel = v10 / max(vprev, 1.0)
    trade_accel = n10 / max(nprev, 1)
    first_price = next((t.price for t in reversed(ts) if t.ts <= now - 10), ts[0].price)
    price_change = (state.last_price / first_price - 1) if first_price else 0.0
    spread = ((state.ask - state.bid) / ((state.ask + state.bid) / 2)) if state.bid > 0 and state.ask >= state.bid else None

    # Extra diagnostics: logged with every tracked signal, NOT part of the score (so alert behaviour is unchanged).
    top_share = max((t.quote_value for t in ts if t.ts >= now - 10), default=0.0) / v10
    buys_n = sum(1 for t in ts if t.ts >= now - 10 and t.buy_aggressor)
    change_60s = (state.last_price / ts[0].price - 1) if (now - ts[0].ts) >= 40 and ts[0].price else None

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
    peers = [s for (ex, _), s in states.items() if s.base == state.base and ex != state.exchange and s.last_event >= now - 5]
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
        "cross_exchange_confirmations": peer_confirm,
        "top_trade_share_pct": round(top_share * 100, 1), "buy_count_pct": round(buys_n / n10 * 100, 1),
        "price_change_60s_pct": round(change_60s * 100, 3) if change_60s is not None else None,
        "venue": state.exchange, "symbol": state.symbol, "base": state.base,
        "price": state.last_price, "updated_at": now,
    }
    state.score, state.metrics = score, metrics
    return score, metrics

async def evaluate_loop() -> None:
    global sequence
    while True:
        now = time.time()
        for state in list(states.values()):
            score, metrics = evaluate(state, now)
            if not metrics:
                continue
            tier = "BREAKOUT" if score >= BREAKOUT_SCORE else ("PRE-PUMP" if score >= PREPUMP_SCORE else None)
            priority = 0 if tier == "BREAKOUT" else 1
            alerted = False
            if tier and now - state.last_alert >= COOLDOWN:
                # Strict quality filters reduce weak alerts and duplicate venue notifications.
                alerted = (metrics["volume_10s_usdt"] >= MIN_VOLUME_10S and metrics["trades_10s"] >= MIN_TRADES
                           and metrics["buy_aggressor_pct"] >= MIN_BUY_RATIO * 100
                           and metrics["cross_exchange_confirmations"] >= MIN_CROSS_CONFIRMATIONS
                           and now - last_base_alert.get(state.base, 0.0) >= COOLDOWN)
            if alerted:
                state.last_alert = now
                last_base_alert[state.base] = now
                sequence += 1
                signal = {**metrics, "tier": tier, "id": sequence, "created_at": now}
                signals.appendleft(signal)
                register_tracking(metrics, tier, "ALERT", now)
                state.last_shadow = now
                last_base_shadow[state.base] = now
                try:
                    alert_queue.put_nowait((priority, sequence, signal))
                except asyncio.QueueFull:
                    log.warning("Cola de alertas llena; se descarta señal %s", state.symbol)
            elif (SHADOW_SCORE > 0 and score >= SHADOW_SCORE and now - state.last_shadow >= SHADOW_COOLDOWN
                  and now - last_base_shadow.get(state.base, 0.0) >= SHADOW_COOLDOWN):
                # Candidate that did NOT alert (below tier or rejected by a filter): tracked to test whether filters help.
                register_tracking(metrics, "SHADOW", "SHADOW", now)
                state.last_shadow = now
                last_base_shadow[state.base] = now
        await asyncio.sleep(0.25)

# ------------------------------- outcome tracking (v3.1) ---------------------
# Before v3.1 alerts were fired and never checked, so a win rate could not be computed. Now every alert (kind=ALERT),
# every near-miss / filtered candidate (SHADOW) and a random control group (BASELINE) is followed after a simulated
# long entry and scored NET of taker fees + slippage. Prices = last trade on the same venue, sampled every 0.5 s.
@dataclass
class Tracked:
    id: int
    kind: str
    tier: str
    venue: str
    symbol: str
    base: str
    score: float
    created_at: float
    entry_at: float
    cost_pct: float
    metrics: dict
    entry: float = 0.0
    mfe: float = 0.0
    mae: float = 0.0
    gross: dict = field(default_factory=dict)
    bracket: str | None = None
    bracket_gross: float = 0.0

pending: dict[int, Tracked] = {}
finished: deque = deque(maxlen=5000)
last_base_shadow: dict[str, float] = {}
track_seq = 0
HISTORY_FILE = os.path.join(DATA_DIR, "outcomes.jsonl") if DATA_DIR else ""


def register_tracking(metrics: dict, tier: str, kind: str, now: float) -> None:
    global track_seq
    if len(pending) >= MAX_PENDING:
        return
    track_seq += 1
    venue = metrics["venue"]
    cost = TAKER_FEE_PCT.get(venue, 0.055) * 2 + SLIPPAGE_PCT * 2   # round trip, in %
    pending[track_seq] = Tracked(track_seq, kind, tier, venue, metrics["symbol"], metrics["base"],
                                 metrics.get("score", 0.0), now, now + ENTRY_DELAY, cost, dict(metrics))


def _finish(t: Tracked) -> None:
    rec = {"id": t.id, "kind": t.kind, "tier": t.tier, "venue": t.venue, "symbol": t.symbol, "base": t.base,
           "score": t.score, "created_at": t.created_at, "entry": t.entry, "cost_pct": round(t.cost_pct, 4),
           "mfe_pct": round(t.mfe, 4), "mae_pct": round(t.mae, 4), "gross": t.gross,
           "bracket": t.bracket, "bracket_gross": round(t.bracket_gross, 4), "metrics": t.metrics}
    finished.append(rec)
    if HISTORY_FILE:
        try:
            with open(HISTORY_FILE, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec) + "\n")
        except OSError:
            log.exception("No se pudo guardar el resultado en %s", HISTORY_FILE)


def load_history() -> None:
    global track_seq
    if not HISTORY_FILE:
        log.warning("DATA_DIR vacío: los resultados solo viven en memoria y se pierden al reiniciar (usa un Volume de Railway)")
        return
    os.makedirs(DATA_DIR, exist_ok=True)
    if not os.path.exists(HISTORY_FILE):
        return
    try:
        with open(HISTORY_FILE, encoding="utf-8") as fh:
            for line in deque(fh, maxlen=finished.maxlen):
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                finished.append(rec)
                track_seq = max(track_seq, int(rec.get("id", 0)))
        log.info("Historial restaurado: %d resultados", len(finished))
    except OSError:
        log.exception("No se pudo leer %s", HISTORY_FILE)


async def track_loop() -> None:
    next_baseline = time.time() + min(60.0, 3600.0 / max(BASELINE_PER_HOUR, 1))
    while True:
        now = time.time()
        for t in list(pending.values()):
            st = states.get((t.venue, t.symbol))
            px = st.last_price if st else 0.0
            if now > t.entry_at + HORIZONS[-1] + 120:      # feed lost / contract delisted: discard, do not bias stats
                pending.pop(t.id, None)
                continue
            if px <= 0 or now < t.entry_at:
                continue
            if not t.entry:
                t.entry = px
                continue
            ret = (px / t.entry - 1) * 100
            t.mfe, t.mae = max(t.mfe, ret), min(t.mae, ret)
            if t.bracket is None:
                if ret >= TP_PCT:
                    t.bracket, t.bracket_gross = "TP", TP_PCT          # conservative: no credit for overshoot
                elif ret <= -SL_PCT:
                    t.bracket, t.bracket_gross = "SL", ret             # may be worse than -SL (gaps / thin books)
            age = now - t.entry_at
            for h in HORIZONS:
                if str(h) not in t.gross and age >= h:
                    t.gross[str(h)] = round(ret, 4)
            if len(t.gross) == len(HORIZONS):
                if t.bracket is None:
                    t.bracket, t.bracket_gross = "TIME", t.gross[str(HORIZONS[-1])]
                pending.pop(t.id, None)
                _finish(t)
        if BASELINE_PER_HOUR > 0 and now >= next_baseline:
            next_baseline = now + 3600.0 / BASELINE_PER_HOUR
            active = [s for s in states.values() if s.last_price > 0 and now - s.last_event < 10]
            if active:
                s = random.choice(active)
                register_tracking({"venue": s.exchange, "symbol": s.symbol, "base": s.base, "score": 0.0,
                                   "price": s.last_price}, "BASELINE", "BASELINE", now)
        await asyncio.sleep(0.5)


def _wilson(wins: int, n: int, z: float = 1.96) -> list:
    if n == 0:
        return [None, None]
    p, d = wins / n, 1 + z * z / n
    centre = (p + z * z / (2 * n)) / d
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return [round(max(0.0, centre - half) * 100, 1), round(min(1.0, centre + half) * 100, 1)]


def _stats(nets: list) -> dict:
    n = len(nets)
    if not n:
        return {"n": 0}
    wins, losses = [x for x in nets if x > 0], [x for x in nets if x <= 0]
    return {"n": n, "winrate_pct": round(len(wins) / n * 100, 1), "winrate_ci95_pct": _wilson(len(wins), n),
            "avg_net_pct": round(sum(nets) / n, 4), "median_net_pct": round(statistics.median(nets), 4),
            "avg_win_pct": round(sum(wins) / len(wins), 4) if wins else 0.0,
            "avg_loss_pct": round(sum(losses) / len(losses), 4) if losses else 0.0,
            "profit_factor": round(sum(wins) / -sum(losses), 2) if losses and sum(losses) < 0 else None}


def _net(rec: dict, h: int) -> float | None:
    g = rec["gross"].get(str(h))
    return None if g is None else g - rec["cost_pct"]


def _bucket(score: float) -> str:
    return "<70" if score < 70 else "70-75" if score < 75 else "75-80" if score < 80 else "80-85" if score < 85 else "85+"


def performance() -> dict:
    rows = list(finished)
    out: dict[str, Any] = {
        "primary_horizon_s": PRIMARY_H, "horizons_s": HORIZONS, "pending": len(pending), "finished": len(rows),
        "assumptions": {"side": "long only", "entry_delay_s": ENTRY_DELAY, "slippage_pct_per_side": SLIPPAGE_PCT,
                        "taker_fee_pct_per_side": TAKER_FEE_PCT, "bracket_tp_pct": TP_PCT, "bracket_sl_pct": SL_PCT,
                        "price_source": "last trade on the alerting venue, sampled every 0.5 s",
                        "note": "winrate = share of trades with net return > 0 AFTER fees+slippage; compare ALERT vs BASELINE"},
        "by_kind": {}}
    for kind in ("ALERT", "SHADOW", "BASELINE"):
        kr = [r for r in rows if r["kind"] == kind]
        out["by_kind"][kind] = {
            "count": len(kr),
            "horizons": {str(h): _stats([x for x in (_net(r, h) for r in kr) if x is not None]) for h in HORIZONS},
            "bracket_tp_sl": _stats([r["bracket_gross"] - r["cost_pct"] for r in kr if r.get("bracket")]),
            "bracket_outcomes": {b: sum(1 for r in kr if r.get("bracket") == b) for b in ("TP", "SL", "TIME")},
            "avg_max_favorable_pct": round(sum(r["mfe_pct"] for r in kr) / len(kr), 3) if kr else None,
            "avg_max_adverse_pct": round(sum(r["mae_pct"] for r in kr) / len(kr), 3) if kr else None}
    alerts = [r for r in rows if r["kind"] == "ALERT"]
    def group(keyfn) -> dict:
        keys = sorted({keyfn(r) for r in alerts}, key=str)
        return {str(k): _stats([x for x in (_net(r, PRIMARY_H) for r in alerts if keyfn(r) == k) if x is not None])
                for k in keys}
    out["alerts_breakdown_primary_horizon"] = {
        "by_venue": group(lambda r: r["venue"]), "by_tier": group(lambda r: r["tier"]),
        "by_score_bucket": group(lambda r: _bucket(r["score"])),
        "by_cross_confirmations": group(lambda r: r["metrics"].get("cross_exchange_confirmations"))}
    return out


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

async def _binance_conn(path: str, streams: list[str]) -> None:
    """One routed Binance connection. Streams go in the URL (documented combined-stream form)."""
    url = f"wss://fstream.binance.com/{path}/stream?streams=" + "/".join(streams)
    async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2**23) as ws:
        log.info("Binance /%s conectado (%d streams)", path, len(streams))
        async for raw in ws:
            try:
                await handle_binance(json.loads(raw))
            except Exception:
                log.debug("Evento Binance inválido", exc_info=True)

async def _binance_loop(path: str, streams: list[str]) -> None:
    # Each connection reconnects on its own, so a failure on /public no longer kills /market (and vice versa),
    # and the REAL cause is logged (a TaskGroup only reported "unhandled errors in a TaskGroup").
    delay = 2
    while True:
        try:
            await _binance_conn(path, streams)
            delay = 2
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            log.warning("Binance /%s caído: %s: %s%s; reintento en %ss", path, type(exc).__name__, exc,
                        f" (HTTP {status})" if status else "", delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

async def binance_worker(symbols: list[str]) -> None:
    # Binance split the USD-M WebSocket: aggTrade on /market, bookTicker on /public.
    agg = [f"{s.lower()}@aggTrade" for s in symbols]
    book = [f"{s.lower()}@bookTicker" for s in symbols]
    await asyncio.gather(_binance_loop("market", agg), _binance_loop("public", book))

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
            try:
                msg = json.loads(raw)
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
                    # Bybit tickers are snapshot+delta: an absent key means "unchanged", not zero.
                    if data.get("bid1Price"):
                        state.bid = as_float(data["bid1Price"])
                    if data.get("ask1Price"):
                        state.ask = as_float(data["ask1Price"])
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
                try:
                    msg = json.loads(raw)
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

async def resilient_worker(exchange: str, worker, symbols: list[str]) -> None:
    delay = 2
    while True:
        try:
            await worker(symbols)
            delay = 2
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            inner = getattr(exc, "exceptions", None)
            detail = "; ".join(f"{type(e).__name__}: {e}" for e in inner) if inner else f"{type(exc).__name__}: {exc}"
            log.warning("WebSocket %s desconectado: %s; reintento en %ss", exchange, detail, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

async def market_supervisor() -> None:
    workers = {"binance": binance_worker, "bybit": bybit_worker, "okx": okx_worker}
    active: dict[str, asyncio.Task] = {}
    active_symbols: dict[str, tuple[str, ...]] = {}
    while True:
        for exchange in EXCHANGES:
            symbols = tuple(universes.get(exchange, []))
            if not symbols:
                continue
            changed = active_symbols.get(exchange) != symbols
            if exchange not in active or active[exchange].done() or changed:
                old = active.get(exchange)
                if old and not old.done():
                    old.cancel()
                    await asyncio.gather(old, return_exceptions=True)
                active[exchange] = asyncio.create_task(resilient_worker(exchange, workers[exchange], list(symbols)))
                active_symbols[exchange] = symbols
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
            f"Datos informativos; no es una predicción ni una orden.")

async def telegram_worker() -> None:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        log.warning("Telegram sin configurar: completa TELEGRAM_TOKEN y TELEGRAM_CHAT_ID")
        return
    assert http_session is not None
    last_send = 0.0
    while True:
        _priority, _seq, signal = await alert_queue.get()
        wait = 1.05 - (time.monotonic() - last_send)
        if wait > 0:
            await asyncio.sleep(wait)
        for attempt in range(4):
            try:
                url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
                async with http_session.post(url, json={"chat_id": TELEGRAM_CHAT_ID,
                    "text": render_alert(signal), "disable_web_page_preview": True}) as response:
                    payload = await response.json()
                    if response.status == 429:
                        await asyncio.sleep(float(payload.get("parameters", {}).get("retry_after", 3)) + 0.5)
                        continue
                    response.raise_for_status()
                last_send = time.monotonic()
                break
            except Exception:
                log.exception("Telegram send failed attempt=%d", attempt + 1)
                await asyncio.sleep(1.5 * (attempt + 1))
        alert_queue.task_done()

# -------------------------------- dashboard -----------------------------------
app = FastAPI(title="PRE-PUMP ENGINE V3.1", docs_url=None, redoc_url=None)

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

@app.get("/api/status")
async def api_status():
    return {"status": "running", "exchanges": {e: len(universes.get(e, [])) for e in EXCHANGES},
            "tracked_symbols": len(states), "signals_in_memory": len(signals),
            "telegram_configured": bool(TELEGRAM_TOKEN and TELEGRAM_CHAT_ID),
            "alert_queue_size": alert_queue.qsize(),
            "max_possible_score": MAX_POSSIBLE_SCORE, "breakout_reachable": BREAKOUT_SCORE <= MAX_POSSIBLE_SCORE,
            "tracking": {"pending": len(pending), "finished": len(finished), "persisted_to_disk": bool(HISTORY_FILE)},
            "universe_refresh_seconds": UNIVERSE_REFRESH,
            "filters": {"prepump_score": PREPUMP_SCORE, "breakout_score": BREAKOUT_SCORE,
                        "min_trades_10s": MIN_TRADES, "min_volume_10s_usdt": MIN_VOLUME_10S,
                        "min_buy_aggressor_pct": round(MIN_BUY_RATIO * 100, 1),
                        "min_cross_exchange_confirmations": MIN_CROSS_CONFIRMATIONS,
                        "alert_cooldown_seconds": COOLDOWN}}

@app.get("/api/performance")
async def api_performance():
    return performance()

@app.get("/api/outcomes")
async def api_outcomes(limit: int = 500, kind: str | None = None):
    rows = [r for r in reversed(finished) if kind is None or r["kind"] == kind.upper()]
    return rows[:max(1, min(limit, 5000))]

DASHBOARD_HTML = r'''<!doctype html>
<html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>PRE-PUMP ENGINE V3</title><style>
:root{color-scheme:dark;font-family:Inter,system-ui,Arial;background:#0b1020;color:#e5e7eb}body{margin:0;padding:24px}header{display:flex;gap:16px;align-items:center;justify-content:space-between;flex-wrap:wrap}.muted{color:#94a3b8}.pill{border:1px solid #334155;border-radius:20px;padding:7px 12px}.cards{display:flex;gap:12px;flex-wrap:wrap;margin:20px 0}.card{background:#121a2d;border:1px solid #26334c;border-radius:12px;padding:14px;min-width:145px}.card strong{display:block;font-size:24px;margin-top:5px}button{background:#1d4ed8;color:white;border:0;border-radius:8px;padding:10px 14px;cursor:pointer}table{width:100%;border-collapse:collapse;background:#121a2d;border-radius:12px;overflow:hidden}th,td{text-align:left;padding:12px;border-bottom:1px solid #26334c;font-size:14px}th{color:#94a3b8}.pre{color:#fbbf24}.break{color:#4ade80}.score{font-weight:700}.empty{text-align:center;padding:35px;color:#94a3b8}@media(max-width:700px){body{padding:12px}th,td{padding:8px 5px;font-size:12px}.hide{display:none}}
</style></head><body><header><div><h1>⚡ PRE-PUMP ENGINE V3</h1><div class="muted">Futures · Binance · Bybit · OKX · balanced detection</div></div><div><span class="pill" id="status">Conectando…</span> <button id="sound">Activar sonido</button></div></header>
<section class="cards"><div class="card">Exchanges activos<strong id="exchanges">—</strong></div><div class="card">Contratos vigilados<strong id="symbols">—</strong></div><div class="card">Alertas en memoria<strong id="count">—</strong></div><div class="card">Telegram<strong id="telegram">—</strong></div><div class="card">Winrate neto alertas<strong id="wr">—</strong></div><div class="card">Expectancy neta<strong id="ex">—</strong></div><div class="card">Winrate aleatorio<strong id="bl">—</strong></div></section>
<h2>Últimas oportunidades</h2><table><thead><tr><th>Hora</th><th>Contrato</th><th>Exchange</th><th>Tipo</th><th>Score</th><th>Vol. 10s</th><th>Compras</th><th class="hide">Δ precio</th></tr></thead><tbody id="rows"><tr><td colspan="8" class="empty">Esperando datos…</td></tr></tbody></table>
<p class="muted">El sonido requiere pulsar «Activar sonido». El panel se actualiza cada segundo. Score heurístico, no probabilidad.</p>
<script>
let soundOn=false,seen=new Set(),audioCtx=null;
document.getElementById('sound').onclick=()=>{audioCtx=new (window.AudioContext||window.webkitAudioContext)();audioCtx.resume();soundOn=true;document.getElementById('sound').textContent='Sonido activado'};
function beep(){if(!soundOn||!audioCtx)return;let o=audioCtx.createOscillator(),g=audioCtx.createGain();o.connect(g);g.connect(audioCtx.destination);o.frequency.value=880;g.gain.value=.07;o.start();o.stop(audioCtx.currentTime+.18)}
function esc(s){return String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function refresh(){try{let [sr,st]=await Promise.all([fetch('/api/signals'),fetch('/api/status')]);let data=await sr.json(),status=await st.json();document.getElementById('status').textContent='● ONLINE';document.getElementById('exchanges').textContent=Object.values(status.exchanges).filter(x=>x>0).length+'/3';document.getElementById('symbols').textContent=status.tracked_symbols;document.getElementById('count').textContent=status.signals_in_memory;document.getElementById('telegram').textContent=status.telegram_configured?'Configurado':'Pendiente';let fresh=data.filter(x=>!seen.has(x.id));fresh.forEach(x=>seen.add(x.id));if(fresh.length)beep();document.getElementById('rows').innerHTML=data.length?data.map(x=>`<tr><td>${new Date(x.created_at*1000).toLocaleTimeString()}</td><td><b>${esc(x.base)}USDT</b></td><td>${esc(x.venue.toUpperCase())}</td><td class="${x.tier==='PRE-PUMP'?'pre':'break'}">${esc(x.tier)}</td><td class="score">${x.score}</td><td>${Number(x.volume_10s_usdt).toLocaleString()}</td><td>${x.buy_aggressor_pct}%</td><td class="hide">${x.price_change_10s_pct}%</td></tr>`).join(''):'<tr><td colspan="8" class="empty">Sin señales todavía. Escaneando…</td></tr>'}catch(e){document.getElementById('status').textContent='● SIN CONEXIÓN'}}
async function perf(){try{let p=await (await fetch('/api/performance')).json(),h=String(p.primary_horizon_s),a=p.by_kind.ALERT.horizons[h]||{},b=p.by_kind.BASELINE.horizons[h]||{};document.getElementById('wr').textContent=a.n?(a.winrate_pct+'% (n='+a.n+', '+h+'s)'):'recogiendo datos…';document.getElementById('ex').textContent=a.n?(a.avg_net_pct+'%'):'—';document.getElementById('bl').textContent=b.n?(b.winrate_pct+'% (n='+b.n+')'):'—'}catch(e){}}
refresh();setInterval(refresh,1000);perf();setInterval(perf,5000);
</script></body></html>'''

# -------------------------------- application ---------------------------------
@app.on_event("startup")
async def startup() -> None:
    global http_session
    http_session = aiohttp.ClientSession(timeout=HTTP_TIMEOUT, headers={"User-Agent": "PrePumpEngineV3/3.1"})
    load_history()
    if BREAKOUT_SCORE > MAX_POSSIBLE_SCORE:
        log.warning("BREAKOUT_SCORE=%s es inalcanzable: el score máximo posible es %s", BREAKOUT_SCORE, MAX_POSSIBLE_SCORE)
    app.state.tasks = [
        asyncio.create_task(refresh_universes()),
        asyncio.create_task(market_supervisor()),
        asyncio.create_task(evaluate_loop()),
        asyncio.create_task(telegram_worker()),
        asyncio.create_task(track_loop()),
    ]

@app.on_event("shutdown")
async def shutdown() -> None:
    for task in getattr(app.state, "tasks", []):
        task.cancel()
    if http_session:
        await http_session.close()

if __name__ == "__main__":
    uvicorn.run("app:app", host=HOST, port=PORT, reload=False, log_level="info")
