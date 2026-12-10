"""
Bitcoin Polymarket Predictor Bot
- /subscribe once -> automatic 2-stage Polymarket alerts, forever
- PRICE SOURCE PRIORITY:
    1. Polymarket's live v2 websocket (ws-live-v2.polymarket.com, ticket
       handshake via /api/ws-ticket) — with schema watchdog + fallback to
       the proven ws-live-data socket if v2 goes silent.
       Channel: price.crypto.twap (chainlink 60s TWAP) — tick-for-tick
       identical to what the game page displays.
    2. Direct BRTI HTTP endpoint (BRTI_DIRECT_URL) if available.
    3. Volume-weighted composite of public BRTI constituent venues
       (Coinbase, Kraken, Bitstamp, Gemini, itBit, Bitfinex, Binance),
       per-venue weight cap, optionally calibrated via /calibrate.
- SNAPSHOT RESILIENCE: if the websocket price is fresh, the snapshot
  survives failures of venue quotes/candles (Binance candle fallback),
  so "brti unavailable — proxy" only happens on a total outage.
- Binance is kept as a divergence check (it is ALSO an index input).
"""

import asyncio
import json
import logging
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import pandas as pd
import websocket  # pip install websocket-client

from telegram import Update
from telegram.ext import (
    Application, CommandHandler, ContextTypes
)

# ================= CONFIG — EDIT THESE =================
TELEGRAM_BOT_TOKEN = os.environ.get(
    "TELEGRAM_BOT_TOKEN", "9063578295:AAHVDmenJ7KkqX7IkDsdo4B-No3wAfel9-Q"
)
SYMBOL = "BTCUSDT"

# Resolution feed the market settles against.
TARGET_SOURCE = "brti"   # only change to "binance" if you trade a
                         # Binance-candle-resolved market instead

# ---- PRIMARY: Polymarket's live price websocket (v2 first) ----
WS_HOST_PRIMARY = "ws-live-v2.polymarket.com"     # needs ticket handshake
WS_HOST_FALLBACK = "ws-live-data.polymarket.com"  # proven frame source
WS_TICKET_URL = f"https://{WS_HOST_PRIMARY}/api/ws-ticket"

# The exact subscription captured from the game page (DevTools).
BRTI_WS_SUBSCRIBE = json.dumps({
    "channel": "price.crypto.twap",
    "filter": {"symbol": "btcusd", "window_seconds": 60, "provider": "chainlink"},
})

# Alternate subscribe schemas in case the v2 gateway wants a different
# shape. The watchdog cycles through these if no price frames arrive.
BRTI_WS_SUBSCRIBE_ALTS = [
    json.dumps({
        "topic": "crypto", "type": "price",
        "filters": "{\"symbols\":[\"BTC\"]}",
    }),
    json.dumps({"action": "subscribe", "symbols": ["BTC"]}),
]

WS_FRESH_MAX_AGE = 10      # ws frame fresh if received within this many secs
WS_WATCHDOG_INTERVAL = 15   # no frames for this long -> cycle schema/reconnect
WS_NO_FRAMES_LIMIT = 3     # after this many schema cycles, switch hosts

# ---- Fallback 1: direct BRTI HTTP endpoint (optional) ----
BRTI_DIRECT_URL = os.environ.get("BRTI_DIRECT_URL", "")
BRTI_CANDIDATE_URLS = [
    BRTI_DIRECT_URL,
    "https://polymarket.com/api/crypto-price?symbol=BTC",
    "https://polymarket.com/api/crypto/midpoint?symbol=BTC",
    "https://www.cfbenchmarks.com/api/indices/BRTI",
]

# ---- Fallback 2: volume-weighted venue composite ----
# LMAX has no public API — /calibrate absorbs its small missing share.
BRTI_MAX_VENUE_WEIGHT = 0.35
QUOTE_BURSTS = 3
CANDLE_VENUES = ["coinbase", "kraken", "bitstamp"]

# Strike-style markets: fixed target price (e.g. 104250.50).
# None = measure delta against the 5-min window's open.
FIXED_TARGET_PRICE = None

# On a degraded/proxy source, skip bets when delta is tighter than this (%).
PROXY_SKIP_DELTA = 0.05

# Direct HTTP feed must agree with the composite within this fraction.
DIRECT_COMPOSITE_TOL = 0.003

# Binance<->index divergence thresholds (basis points).
DIVERGENCE_ABS_BPS = 4.0
DIVERGENCE_FLIP_RISK = 1.25

# Polymarket alert timing
LEAD_SECONDS_MIN = 180
LEAD_SECONDS_MAX = 210
CONFIRM_AT = 60
CONFIRM_THRESHOLD = 65
# ======================================================

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

ALERT_CHAT_IDS = set()

# ---------- LOW-LEVEL HTTP ----------

HEADERS = {"User-Agent": "Mozilla/5.0"}

# Binance public market-data mirror — identical data to api.binance.com,
# but NOT geo-blocked (api.binance.com returns 451 on US/cloud IPs).
BINANCE_BASE = "https://data-api.binance.vision"

SOURCES = ["binance", "coinbase", "kraken"]
_active_source = None


def _jget(url, timeout=3.5):
    r = requests.get(url, timeout=timeout, headers=HEADERS)
    r.raise_for_status()
    return r.json()


# =====================================================================
# PRIMARY SOURCE: POLYMARKET LIVE PRICE WEBSOCKET (v2 + fallback host)
# =====================================================================

_ws_price = None
_ws_price_ts = 0.0     # epoch secs derived from the frame's own timestamp
_ws_recv_ts = 0.0     # epoch secs when we last received a frame
_ws_lock = threading.Lock()
_ws_app_ref = None
_ws_sub_index = 0     # which subscribe schema we're currently using
_ws_host = None        # "v2" or "fallback"
_ws_fail_count = 0     # consecutive watchdog failures on current host


def _parse_price_frame(message):
    """Parse Polymarket's price.crypto.twap frames:
    {"full_accuracy_value": "47524.09...", "source": "chainlink",
     "symbol": "btcusd", "timestamp": 1796933104000,
     "value": 47524.09..., "window_seconds": 60}
    Ignores everything else (acks, activity/trades frames, etc.)."""
    try:
        data = json.loads(message)
    except (ValueError, TypeError):
        return None, None
    if not isinstance(data, dict):
        return None, None

    # Only accept the price channel we subscribed to
    if data.get("symbol", "").lower() != "btcusd":
        return None, None

    # Prefer full-precision string, fall back to numeric value
    p = None
    for key in ("full_accuracy_value", "value", "price"):
        if key in data:
            try:
                cand = float(data[key])
                if 1000 < cand < 1_000_000:
                    p = cand
                    break
            except (TypeError, ValueError):
                continue
    ts_ms = data.get("timestamp")
    return p, ts_ms


def _ws_on_message(ws, message):
    global _ws_price, _ws_price_ts, _ws_recv_ts, _ws_fail_count
    p, ts_ms = _parse_price_frame(message)
    if p is None:
        return
    with _ws_lock:
        _ws_price = p
        _ws_price_ts = (ts_ms / 1000.0) if ts_ms else time.time()
        _ws_recv_ts = time.time()
        _ws_fail_count = 0  # frames flowing — reset the watchdog state


def _build_subscribe_msg():
    subs = [BRTI_WS_SUBSCRIBE] + BRTI_WS_SUBSCRIBE_ALTS
    return subs[_ws_sub_index % len(subs)]


def _ws_on_open(ws):
    logger.info(f"Polymarket live price ws connected ({_ws_host})")
    for attempt in range(3):
        try:
            ws.send(_build_subscribe_msg())
            return
        except Exception as e:
            logger.warning(f"WS subscribe send failed: {e}")
            time.sleep(1)


def _get_ws_ticket():
    """Fetch a fresh connect ticket from the v2 gateway."""
    r = requests.get(
        WS_TICKET_URL, timeout=5,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Origin": "https://polymarket.com",
            "Referer": "https://polymarket.com/",
        },
    )
    r.raise_for_status()
    j = r.json()
    # Handle the likely response shapes:
    if isinstance(j, dict):
        if "ticket" in j:
            return j["ticket"]
        if isinstance(j.get("data"), dict) and "ticket" in j["data"]:
            return j["data"]["ticket"]
    if isinstance(j, str):
        return j
    raise RuntimeError(f"unrecognized ws-ticket response: {str(j)[:200]}")


def _connect_url():
    """Build the socket URL for whichever host we're on right now."""
    if _ws_host == "v2":
        try:
            ticket = _get_ws_ticket()
            logger.info("Got ws ticket — connecting to v2 socket")
            return f"wss://{WS_HOST_PRIMARY}/?ticket={ticket}"
        except Exception as e:
            logger.warning(f"ws-ticket fetch failed ({e}) — v2 without ticket")
            return f"wss://{WS_HOST_PRIMARY}/"
    return f"wss://{WS_HOST_FALLBACK}/"


def _ws_no_frames_watchdog():
    """If connected but no price frames within WS_WATCHDOG_INTERVAL:
    - cycle to the next subscribe schema and reconnect;
    - after WS_NO_FRAMES_LIMIT cycles, switch hosts (v2 <-> fallback)."""
    global _ws_sub_index, _ws_fail_count, _ws_host
    while True:
        time.sleep(WS_WATCHDOG_INTERVAL)
        with _ws_lock:
            got_frames = (time.time() - _ws_recv_ts) < WS_WATCHDOG_INTERVAL \
                and _ws_price is not None
            fails = _ws_fail_count
        if got_frames:
            continue
        _ws_fail_count = fails + 1
        _ws_sub_index += 1
        logger.warning(
            f"No price frames ({_ws_fail_count}) — cycling subscribe schema "
            f"#{_ws_sub_index % (1 + len(BRTI_WS_SUBSCRIBE_ALTS))}"
        )
        if _ws_fail_count >= WS_NO_FRAMES_LIMIT:
            # v2 not delivering — switch to the proven fallback host
            # (or back to v2 if the fallback itself ever fails)
            new_host = "v2" if _ws_host == "fallback" else "fallback"
            logger.warning(
                f"Switching ws host: {_ws_host} -> {new_host} "
                f"({WS_HOST_PRIMARY if new_host == 'v2' else WS_HOST_FALLBACK})"
            )
            _ws_host = new_host
            _ws_fail_count = 0
        # close the active socket; _ws_loop reconnects with new schema/host
        try:
            if _ws_app_ref:
                _ws_app_ref.close()
        except Exception:
            pass


def _ws_loop():
    global _ws_app_ref, _ws_host
    _ws_host = "v2"  # start on v2; watchdog can demote to fallback
    backoff = 3
    while True:
        url = _connect_url()
        _ws_app_ref = ws = websocket.WebSocketApp(
            url,
            header=["Origin: https://polymarket.com", "User-Agent: Mozilla/5.0"],
            on_open=_ws_on_open,
            on_message=_ws_on_message,
            on_error=lambda ws, e: logger.warning(f"price ws error: {e}"),
            on_close=lambda ws, c, m: logger.info("price ws closed — reconnecting"),
        )
        try:
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            logger.warning(f"price ws crashed: {e} — restarting")
        time.sleep(backoff)
        backoff = min(backoff * 2, 60)


def _start_ws_keeper():
    threading.Thread(target=_ws_loop, daemon=True).start()
    threading.Thread(target=_ws_no_frames_watchdog, daemon=True).start()
    logger.info(
        f"Polymarket live price ws keeper started "
        f"(primary: {WS_HOST_PRIMARY}, fallback: {WS_HOST_FALLBACK})"
    )


def _ws_fresh_price(max_age=WS_FRESH_MAX_AGE):
    """Fresh = received <10s ago AND the frame's own timestamp <60s old."""
    with _ws_lock:
        p, ts, recv = _ws_price, _ws_price_ts, _ws_recv_ts
    if p is None:
        return None
    now = time.time()
    if (now - recv) > max_age:
        return None
    if (now - ts) > 60:  # frame's own timestamp — catches a stalled feed
        return None
    return p


# =====================================================================
# FALLBACK 2: VENUE QUOTES (mid + 24h volume, parallel bursts)
# =====================================================================

def _quote_coinbase():
    j = _jget("https://api.exchange.coinbase.com/products/BTC-USD/ticker")
    mid = (float(j["bid"]) + float(j["ask"])) / 2.0
    return mid, float(j.get("volume") or 0) * mid


def _quote_kraken():
    j = _jget("https://api.kraken.com/0/public/Ticker?pair=XBTUSD")
    r = j["result"]
    k = r.get("XXBTZUSD") or next(iter(r))
    mid = (float(r[k]["b"][0]) + float(r[k]["a"][0])) / 2.0
    return mid, float(r[k]["v"][1]) * mid


def _quote_bitstamp():
    j = _jget("https://www.bitstamp.net/api/v2/ticker/btcusd/")
    mid = (float(j["bid"]) + float(j["ask"])) / 2.0
    return mid, float(j.get("volume") or 0) * mid


def _quote_gemini():
    j = _jget("https://api.gemini.com/v1/pubticker/btcusd")
    mid = (float(j["bid"]) + float(j["ask"])) / 2.0
    return mid, float(j.get("volume") or 0) * mid


def _quote_itbit():
    j = _jget("https://api.itbit.com/v1/markets/XBTUSD/ticker")
    mid = (float(j["bid"]) + float(j["ask"])) / 2.0
    return mid, float(j.get("volume24h") or 0) * mid


def _quote_bitfinex():
    # [SYM, BID, BID_SZ, ASK, ASK_SZ, CHG, REL, LAST, VOL, HI, LO]
    j = _jget("https://api-pub.bitfinex.com/v2/tickers?symbols=tBTCUSD")
    row = j[0]
    mid = (float(row[1]) + float(row[3])) / 2.0
    return mid, float(row[8]) * mid


def _quote_binance():
    j = _jget(f"{BINANCE_BASE}/api/v3/ticker/24hr?symbol=BTCUSDT")
    mid = (float(j["bidPrice"]) + float(j["askPrice"])) / 2.0
    return mid, float(j.get("quoteVolume") or 0)


VENUE_QUOTERS = {
    "coinbase":  _quote_coinbase,
    "kraken":    _quote_kraken,
    "bitstamp":  _quote_bitstamp,
    "gemini":    _quote_gemini,
    "itbit":     _quote_itbit,
    "bitfinex":  _quote_bitfinex,
    "binance":   _quote_binance,
}


def _one_burst():
    """One simultaneous quote from every venue (~250-400ms total)."""
    out = {}
    with ThreadPoolExecutor(max_workers=len(VENUE_QUOTERS)) as ex:
        futs = {ex.submit(fn): name for name, fn in VENUE_QUOTERS.items()}
        for f in as_completed(futs):
            name = futs[f]
            try:
                out[name] = f.result(timeout=4)
            except Exception as e:
                logger.debug(f"{name} quote burst failed: {e}")
    return out


def _fetch_venue_quotes():
    """QUOTE_BURSTS rapid bursts; median mid per venue, freshest volume."""
    mids = {n: [] for n in VENUE_QUOTERS}
    vols = {}
    for i in range(QUOTE_BURSTS):
        if i:
            time.sleep(0.15)
        burst = _one_burst()
        for name, (mid, vol) in burst.items():
            mids[name].append(mid)
            vols[name] = vol
    quotes = {
        n: (sorted(m)[len(m) // 2], vols.get(n, 0.0))
        for n, m in mids.items() if m
    }
    if not quotes:
        raise RuntimeError("no venue quotes available")
    return quotes


def _capped_volume_weights(vols):
    """Volume shares with a per-venue cap (water-filling), per BRTI
    methodology: no single exchange dominates the index."""
    cap = BRTI_MAX_VENUE_WEIGHT
    total = float(sum(vols.values())) or 1.0
    w = {n: v / total for n, v in vols.items()}
    for _ in range(50):
        over = [n for n in w if w[n] > cap + 1e-9]
        if not over:
            break
        excess = sum(w[n] - cap for n in over)
        for n in over:
            w[n] = cap
        live = sum(v for n, v in w.items() if v < cap)
        if live <= 0:
            break
        for n in w:
            if w[n] < cap:
                w[n] += excess * (w[n] / live)
    return w


def _index_from_quotes(quotes):
    vols = {n: max(v, 1.0) for n, (m, v) in quotes.items()}
    w = _capped_volume_weights(vols)
    return sum(w[n] * quotes[n][0] for n in quotes)


def _candle_anchor_from_quotes(quotes):
    """Equal-weight level of the candle venues, measured in the SAME burst.
    Used to basis-shift the candle history onto the live price level."""
    vals = [quotes[n][0] for n in CANDLE_VENUES if n in quotes]
    if not vals:
        return None
    return sum(vals) / len(vals)


# =====================================================================
# CALIBRATION (residual bias vs Polymarket display)
# =====================================================================

CALIB_FILE = "brti_calibration.txt"
_calib_bps = None


def _load_calib():
    global _calib_bps
    try:
        with open(CALIB_FILE) as f:
            _calib_bps = float((f.read().strip() or "0"))
    except Exception:
        _calib_bps = 0.0


def _apply_calibration(price):
    global _calib_bps
    if _calib_bps is None:
        _load_calib()
    if not _calib_bps:
        return price
    return price * (1.0 + _calib_bps / 10_000.0)


# =====================================================================
# FALLBACK 1: DIRECT BRTI HTTP ENDPOINT (auto-detected)
# =====================================================================

_direct_ok = None


def _plausible_btc(v):
    return v is not None and 1000 < v < 1_000_000


def _find_price(obj):
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, str) and k.lower() in (
                "price", "value", "index_value", "indexvalue", "last", "close",
                "brti", "index",
            ):
                try:
                    f = float(v)
                    if _plausible_btc(f):
                        return f
                except ValueError:
                    pass
            found = _find_price(v)
            if found:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = _find_price(v)
            if found:
                return found
    elif isinstance(obj, (int, float)):
        f = float(obj)
        if _plausible_btc(f):
            return f
    return None


def _try_url(url):
    if not url:
        return None
    try:
        r = requests.get(url, timeout=3, headers=HEADERS)
        r.raise_for_status()
        try:
            return _find_price(r.json())
        except ValueError:
            return None
    except Exception as e:
        logger.debug(f"BRTI candidate {url} failed: {e}")
        return None


def _brti_direct_price():
    global _direct_ok

    if _direct_ok is not None:
        v = _try_url(BRTI_CANDIDATE_URLS[_direct_ok])
        if v:
            return v
        _direct_ok = None

    for i, url in enumerate(BRTI_CANDIDATE_URLS):
        v = _try_url(url)
        if v:
            _direct_ok = i
            logger.info(f"BRTI direct endpoint active: {url}")
            return v
    return None


# =====================================================================
# LIVE INDEX — priority: websocket > direct HTTP > calibrated composite
# =====================================================================

def _brti_live():
    """Returns (price, mode, composite_raw, direct, candle_anchor).
    Raises only if nothing at all is available."""
    # Composite is always built when possible — needed for candle
    # anchoring + sanity checks. Failure here is NOT fatal.
    quotes = None
    composite = None
    candle_anchor = None
    try:
        quotes = _fetch_venue_quotes()
        composite = _index_from_quotes(quotes)
        candle_anchor = _candle_anchor_from_quotes(quotes)
    except Exception as e:
        logger.warning(f"venue quote burst failed ({e}) — ws/direct only")

    # 1) Polymarket's own displayed stream — tick-for-tick identical
    ws_price = _ws_fresh_price()
    if ws_price is not None:
        mode = f"Polymarket live ws [{_ws_host}] (chainlink 60s twap)"
        return ws_price, mode, composite, ws_price, candle_anchor

    # 2) Direct HTTP BRTI endpoint if available and sane
    if composite is not None:
        direct = _brti_direct_price()
        if direct is not None:
            if abs(direct - composite) / composite <= DIRECT_COMPOSITE_TOL:
                return direct, "BRTI direct", composite, direct, candle_anchor
            logger.warning(
                f"BRTI direct {direct:,.2f} implausible vs composite "
                f"{composite:,.2f} — using composite"
            )

    # 3) Calibrated volume-weighted composite
    if composite is not None:
        calibrated = _apply_calibration(composite)
        mode = (
            f"vw-composite(x{len(quotes)}, "
            f"{int(BRTI_MAX_VENUE_WEIGHT*100)}% cap"
            + (f", calib {_calib_bps:+.1f}bps" if _calib_bps else "")
            + ")"
        )
        return calibrated, mode, composite, None, candle_anchor

    # Nothing at all worked
    raise RuntimeError("ws stale, no direct endpoint, no venue quotes")


def _current_raw_composite():
    """Uncalibrated composite — used by /calibrate to measure bias."""
    return _index_from_quotes(_fetch_venue_quotes())


# =====================================================================
# CANDLE / WINDOW-OPEN HISTORY (klines)
# =====================================================================

def _binance_klines(symbol, interval, limit):
    url = f"{BINANCE_BASE}/api/v3/klines"
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    r = requests.get(url, params=params, timeout=8, headers=HEADERS)
    r.raise_for_status()
    df = pd.DataFrame(r.json(), columns=[
        "open_time", "open", "high", "low", "close", "volume",
        "close_time", "qav", "trades", "tbb", "tbq", "ignore"
    ])
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    return df


def _binance_price(symbol):
    url = f"{BINANCE_BASE}/api/v3/ticker/price?symbol={symbol}"
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    return float(r.json()["price"])


def _coinbase_klines(symbol, interval, limit):
    gran = {"5m": 300, "1m": 60}[interval]
    url = (
        f"https://api.exchange.coinbase.com/products/BTC-USD/candles"
        f"?granularity={gran}"
    )
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    data = list(reversed(r.json()))[-limit:]
    df = pd.DataFrame(data, columns=["time", "low", "high", "open", "close", "volume"])
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    df["time"] = df["time"].astype(int)
    return df


def _coinbase_price(symbol):
    url = "https://api.exchange.coinbase.com/products/BTC-USD/ticker"
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    return float(r.json()["price"])


def _kraken_klines(symbol, interval, limit):
    gran = {"5m": 5, "1m": 1}[interval]
    url = "https://api.kraken.com/0/public/OHLC"
    params = {"pair": "XBTUSD", "interval": gran}
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    result = r.json()["result"]
    key = [k for k in result if k != "last"][0]
    data = result[key][-limit:]
    df = pd.DataFrame(
        data, columns=["time", "open", "high", "low", "close", "vwap", "volume", "count"]
    )
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    df["time"] = df["time"].astype(int)
    return df


def _kraken_price(symbol):
    url = "https://api.kraken.com/0/public/Ticker?pair=XBTUSD"
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    result = r.json()["result"]
    key = list(result.keys())[0]
    return float(result[key]["c"][0])


def _bitstamp_klines(symbol, interval, limit):
    step = {"5m": 300, "1m": 60}[interval]
    url = "https://www.bitstamp.net/api/v2/ohlc/btcusd/"
    params = {"step": step, "limit": limit}
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    df = pd.DataFrame(r.json()["data"])
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    df["timestamp"] = df["timestamp"].astype(int)
    return df


def _bitstamp_price(symbol):
    url = "https://www.bitstamp.net/api/v2/ticker/btcusd/"
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    return float(r.json()["last"])


_SOLVERS = {
    "binance":   (_binance_klines, _binance_price),
    "coinbase":  (_coinbase_klines, _coinbase_price),
    "kraken":    (_kraken_klines, _kraken_price),
    "bitstamp":  (_bitstamp_klines, _bitstamp_price),
}

_TIME_COL = {"coinbase": "time", "kraken": "time", "bitstamp": "timestamp"}


def _get(source, kind, symbol, interval, limit, retries=2):
    fn = _SOLVERS[source][0] if kind == "klines" else _SOLVERS[source][1]
    last_err = None
    for attempt in range(retries + 1):
        try:
            return fn(symbol, interval, limit) if kind == "klines" else fn(symbol)
        except Exception as e:
            last_err = e
            logger.warning(f"{source} {kind} attempt {attempt+1} failed: {e}")
            time.sleep(1 if kind == "price" else 0.5)
    raise last_err


def fetch_klines(symbol, interval, limit=200):
    global _active_source
    order = ([_active_source] if _active_source else []) + [
        s for s in SOURCES if s != _active_source
    ]
    last_err = None
    for source in order:
        try:
            df = _get(source, "klines", symbol, interval, limit, retries=1)
            if _active_source != source:
                logger.info(f"Data source switched to: {source}")
            _active_source = source
            return df
        except Exception as e:
            last_err = e
    raise RuntimeError(f"All data sources failed for klines: {last_err}")


def get_current_price(symbol):
    global _active_source
    order = ([_active_source] if _active_source else []) + [
        s for s in SOURCES if s != _active_source
    ]
    last_err = None
    for source in order:
        try:
            price = _get(source, "price", symbol, None, None, retries=1)
            if _active_source != source:
                logger.info(f"Price source switched to: {source}")
            _active_source = source
            return price
        except Exception as e:
            last_err = e
    raise RuntimeError(f"All data sources failed for price: {last_err}")


def _brti_composite_parts():
    """Window-open price and 1m close series across the candle venues,
    timestamp-aligned. Level-biased; corrected by the caller."""
    now = int(time.time())
    win_start = now - (now % 300)

    def _venue_history(venue):
        open_val, minute_closes = None, []
        tcol = _TIME_COL[venue]
        kfn = _SOLVERS[venue][0]
        try:
            df5 = kfn(SYMBOL, "5m", 2)
            rows = df5[df5[tcol] == win_start]
            if not rows.empty:
                open_val = float(rows.iloc[-1]["open"])
        except Exception as e:
            logger.warning(f"BRTI venue {venue} 5m klines failed: {e}")
        try:
            df1 = kfn(SYMBOL, "1m", 10)
            minute_closes = [(int(r[tcol]), float(r["close"])) for _, r in df1.iterrows()]
        except Exception as e:
            logger.warning(f"BRTI venue {venue} 1m klines failed: {e}")
        return open_val, minute_closes

    open_vals, per_ts = [], {}
    with ThreadPoolExecutor(max_workers=len(CANDLE_VENUES)) as ex:
        for open_val, closes in ex.map(_venue_history, CANDLE_VENUES):
            if open_val is not None:
                open_vals.append(open_val)
            for ts, c in closes:
                per_ts.setdefault(ts, []).append(c)

    if not open_vals:
        raise RuntimeError("no venue had the current window's open")
    if len(per_ts) < 3:
        raise RuntimeError("insufficient 1m history across BRTI venues")

    open_price = sum(open_vals) / len(open_vals)
    closes = [sum(v) / len(v) for _, v in sorted(per_ts.items())][-8:]
    return open_price, closes


# =====================================================================
# SHARED SNAPSHOT
# =====================================================================

def _finish_snapshot(base, ref_price, price, closes, brti_price, binance_price):
    delta = (price - ref_price) / ref_price * 100

    if FIXED_TARGET_PRICE is not None:
        ref_price = FIXED_TARGET_PRICE
        delta = (price - ref_price) / ref_price * 100

    series = closes + [price]
    if len(series) < 4:
        raise RuntimeError("not enough candle history for momentum")
    momentum_3m = price - series[-4]
    accel = (price - series[-2]) - (series[-2] - series[-4])
    greens = sum(
        1 for i in range(len(series) - 4, len(series))
        if i > 0 and series[i] > series[i - 1]
    )

    div_bps = None
    flip_risk = False
    if brti_price and binance_price:
        div_bps = (binance_price - brti_price) / brti_price * 10_000
        delta_bps = abs(delta) * 100
        if abs(div_bps) >= max(
            DIVERGENCE_ABS_BPS, delta_bps * DIVERGENCE_FLIP_RISK
        ):
            flip_risk = True

    base.update({
        "price": price, "open_price": ref_price, "delta": delta,
        "momentum": momentum_3m, "accel": accel, "greens": greens,
        "brti_price": brti_price, "binance_price": binance_price,
        "divergence_bps": div_bps, "flip_risk": flip_risk,
    })
    return base


def _snapshot_brti():
    # ---------------------------------------------------------------
    # 1) Live price — HARDENED: if the full _brti_live() chain fails
    #    but the websocket has a fresh price, use it standalone.
    # ---------------------------------------------------------------
    try:
        price, mode, composite, direct, candle_anchor = _brti_live()
    except Exception as e:
        logger.warning(f"_brti_live failed ({e}) — trying ws price standalone")
        price = _ws_fresh_price()
        if price is None:
            raise  # genuinely nothing available -> proxy fallback
        mode, composite, direct = (
            "Polymarket live ws [standalone]", None, price,
        )
        candle_anchor = None

    # ---------------------------------------------------------------
    # 2) Candle history — HARDENED: primary = USD venues; fallback =
    #    Binance candles (basis-shifted onto the live price level).
    # ---------------------------------------------------------------
    try:
        open_price, closes = _brti_composite_parts()
        # Basis-shift onto the live price level
        if candle_anchor is not None and candle_anchor > 0:
            offset = (direct if direct is not None else price) - candle_anchor
            open_price += offset
            closes = [c + offset for c in closes]
    except Exception as e:
        logger.warning(f"composite parts failed ({e}) — using Binance candles")
        try:
            df5 = _binance_klines(SYMBOL, "5m", 1)
            open_price = float(df5.iloc[-1]["open"])
            df1 = _binance_klines(SYMBOL, "1m", 8)
            closes = df1["close"].tolist()
        except Exception as e2:
            raise RuntimeError(f"no candle history at all: {e2}")
        # Binance candles are on Binance's level — shift them onto the
        # live price level so the delta is honest.
        try:
            bnow = _binance_price(SYMBOL)
            offset = price - bnow
            open_price += offset
            closes = [c + offset for c in closes]
        except Exception:
            pass  # skip shift if binance spot call failed

    try:
        binance_price = _binance_price(SYMBOL)
    except Exception:
        binance_price = None

    return _finish_snapshot(
        {"source": f"CF BRTI ({mode})", "on_target": True},
        open_price, price, closes, price, binance_price,
    )


def _snapshot_binance():
    df5 = fetch_klines(SYMBOL, "5m", limit=1)
    open_price = df5.iloc[-1]["open"]
    binance_price = get_current_price(SYMBOL)
    df1 = fetch_klines(SYMBOL, "1m", limit=8)
    closes = df1["close"].tolist()
    try:
        price, _, _, _, _ = _brti_live()
    except Exception:
        price = None
    return _finish_snapshot(
        {"source": str(_active_source), "on_target": (TARGET_SOURCE == "binance")},
        open_price, binance_price, closes, price, binance_price,
    )


def _snapshot():
    if TARGET_SOURCE == "brti":
        try:
            return _snapshot_brti()
        except Exception as e:
            logger.warning(f"BRTI snapshot failed ({e}) — falling back to binance chain")
            s = _snapshot_binance()
            s["on_target"] = False
            s["source"] += " (BRTI unavailable — proxy)"
            return s
    return _snapshot_binance()


async def _snapshot_async():
    return await asyncio.to_thread(_snapshot)


def _source_line(s):
    line = f"📡 Target: {s['source']}"
    if s.get("divergence_bps") is not None:
        line += (
            f"\n🟣 Index ${s['brti_price']:,.2f} | Binance ${s['binance_price']:,.2f}"
            f" (Δ {s['divergence_bps']:+.1f} bps)"
        )
    if not s.get("on_target", True):
        line += "\n⚠️ Proxy — delta may differ from the market's resolution feed"
    return line


def _seconds_to_close():
    return (300 - (time.time() % 300)) % 300


# =====================================================================
# STAGE 1: EARLY PREDICTION
# =====================================================================

async def polymarket_alert(context: ContextTypes.DEFAULT_TYPE):
    if not ALERT_CHAT_IDS:
        return
    try:
        s = await _snapshot_async()
        delta, momentum, accel, greens = (
            s["delta"], s["momentum"], s["accel"], s["greens"]
        )
        on_target = s["on_target"]

        up_score = 0
        up_score += 2 if delta > 0 else -2
        up_score += 3 if momentum > 0 else -3
        up_score += 2 if accel > 0 else -2
        if greens >= 3:
            up_score += 1
        elif greens <= 1:
            up_score -= 1

        if abs(delta) > 0.08 and (delta > 0) == (up_score > 0):
            rec = "UP" if delta > 0 else "DOWN"
            conf = 70 + min(15, abs(delta) * 60)
            edge = "✅ Strong delta + momentum aligned — solid favorite"
        elif abs(up_score) >= 5:
            rec = "UP" if up_score > 0 else "DOWN"
            conf, edge = 68, "⚡ Strong momentum regime — ride it"
        elif abs(up_score) >= 3:
            rec = "UP" if up_score > 0 else "DOWN"
            conf, edge = 58, "🎲 Leaning one way — normal bet"
        elif abs(delta) > 0.08:
            rec = "UP" if up_score > 0 else "DOWN"
            conf, edge = 55, "🔄 Momentum opposing big delta — flip candidate"
        else:
            rec, conf = "SKIP", 50
            edge = "🤷 Choppy — no edge this window"

        if rec != "SKIP" and not on_target and abs(delta) < PROXY_SKIP_DELTA:
            rec, conf = "SKIP", 50
            edge = "🫤 Too close to call on a proxy price source"

        if s["flip_risk"] and rec != "SKIP":
            edge += " | ⚠️ Binance↔BRTI divergence exceeds the delta — cross-feed flip risk"

        secs_left = int(_seconds_to_close())
        unsure = (rec != "SKIP") and (conf < CONFIRM_THRESHOLD or s["flip_risk"])

        if unsure:
            confirm_in = secs_left - CONFIRM_AT
            if confirm_in > 5:
                context.job_queue.run_once(
                    polymarket_confirm,
                    when=confirm_in,
                    data={"stage1": s, "rec": rec, "conf": conf},
                )

        if rec == "SKIP":
            msg = (
                f"🟣 <b>POLYMARKET 1️⃣ — {secs_left//60}m{secs_left%60:02d}s to close</b>\n"
                f"━━━━━━━━━━━━━━━\n"
                f"💵 ${s['price']:,.2f} | Reference: ${s['open_price']:,.2f}\n"
                f"📊 Delta: {delta:+.4f}% | ⚡ Momentum: {momentum:+,.2f}\n\n"
                f"👉 <b>SKIP this window</b>\n{edge}"
            )
        else:
            confirm_note = (
                f"\n\n🔔 <b>Confirmation check at {CONFIRM_AT}s before close — "
                f"hold your order until then.</b>" if unsure else
                f"\n\n✅ <b>Confident enough — no confirmation needed.</b>"
            )
            msg = (
                f"🟣 <b>POLYMARKET 1️⃣ — {secs_left//60}m{secs_left%60:02d}s to close</b>\n"
                f"━━━━━━━━━━━━━━━\n"
                f"💵 ${s['price']:,.2f} | Reference: ${s['open_price']:,.2f}\n"
                f"📊 Delta: {delta:+.4f}%\n"
                f"⚡ Momentum: {momentum:+,.2f} | 🏎️ Accel: {accel:+,.2f}\n"
                f"🕯️ Greens: {greens}/4\n\n"
                f"👉 <b>Tentative bet: {rec}</b> ({conf:.0f}% confidence)\n"
                f"{edge}{confirm_note}"
            )

        msg += f"\n\n{_source_line(s)}"

        for chat_id in ALERT_CHAT_IDS:
            try:
                await context.bot.send_message(chat_id, msg, parse_mode="HTML")
            except Exception as e:
                logger.warning(f"Send failed to {chat_id}: {e}")

    except Exception as e:
        logger.error(f"Polymarket alert failed: {e}")


# =====================================================================
# STAGE 2: 60s CONFIRMATION
# =====================================================================

async def polymarket_confirm(context: ContextTypes.DEFAULT_TYPE):
    if not ALERT_CHAT_IDS:
        return
    try:
        job = context.job
        stage1 = job.data["stage1"]
        rec = job.data["rec"]

        s = await _snapshot_async()
        delta, momentum = s["delta"], s["momentum"]
        old_delta = stage1["delta"]
        secs_left = int(_seconds_to_close())

        if (delta > 0) != (rec == "UP"):
            verdict = "🚨 FLIP IN PROGRESS"
            action = f"Bet was {rec} — price has crossed the reference!"
            detail = f"Delta flipped to {delta:+.4f}% (was {old_delta:+.4f}%)"
            emoji = "🚨"
        elif abs(delta) < abs(old_delta) * 0.5 and abs(delta) < 0.02:
            verdict = "⚠️ FADING"
            action = "Edge shrinking toward reference — consider skipping"
            detail = f"Delta collapsed {old_delta:+.4f}% → {delta:+.4f}%"
            emoji = "⚠️"
        elif momentum != 0 and ((momentum > 0) == (delta > 0)):
            verdict = "✅ STILL GOOD — CONFIRMED"
            action = f"Bet {rec} holds. Delta extended to {delta:+.4f}%"
            detail = "Momentum still agreeing with the delta"
            emoji = "✅"
        else:
            verdict = "⚖️ NEUTRAL — judgment call"
            action = "Delta holding but momentum unclear"
            detail = f"Delta now {delta:+.4f}%"
            emoji = "⚖️"

        msg = (
            f"🟣 <b>POLYMARKET 2️⃣ — CONFIRMATION</b>\n"
            f"{emoji} <b>{secs_left}s before close!</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"💵 ${s['price']:,.2f} | Reference: ${s['open_price']:,.2f}\n"
            f"📊 Delta now: {delta:+.4f}% (was {old_delta:+.4f}%)\n"
            f"⚡ Momentum now: {momentum:+,.2f}\n\n"
            f"{emoji} <b>{verdict}</b>\n"
            f"👉 {action}\n{detail}\n\n"
            f"<i>Place or cancel your order NOW.</i>"
        )

        if s["flip_risk"]:
            msg += (
                f"\n\n⚠️ <b>Cross-feed divergence {s['divergence_bps']:+.1f} bps "
                f"exceeds the delta — feeds disagree on direction.</b>"
            )
        if not s["on_target"]:
            msg = (
                f"⚠️ <b>NON-RESOLUTION SOURCE — be conservative on close calls</b>\n"
                + msg
            )
        msg += f"\n\n{_source_line(s)}"

        for chat_id in ALERT_CHAT_IDS:
            try:
                await context.bot.send_message(chat_id, msg, parse_mode="HTML")
            except Exception as e:
                logger.warning(f"Send failed to {chat_id}: {e}")

    except Exception as e:
        logger.error(f"Polymarket confirm failed: {e}")


# =====================================================================
# SELF-PERPETUATING SCHEDULER (drift-free)
# =====================================================================

def _next_alert_delay():
    secs_to_close = _seconds_to_close()
    lead = random.uniform(LEAD_SECONDS_MIN, LEAD_SECONDS_MAX)
    delay = secs_to_close - lead
    if delay < 5:
        delay += 300
    return delay


async def _polymarket_cycle(context: ContextTypes.DEFAULT_TYPE):
    await polymarket_alert(context)
    context.job_queue.run_once(_polymarket_cycle, when=_next_alert_delay())


def schedule_polymarket(app):
    app.job_queue.run_once(_polymarket_cycle, when=_next_alert_delay())


# =====================================================================
# TELEGRAM COMMANDS
# =====================================================================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 Welcome to the Bitcoin Polymarket Predictor!\n\n"
        "⚡ /subscribe — turn ON automatic 5-min window alerts\n"
        "🔕 /unsubscribe — turn them off\n"
        "💵 /price — instant BTC snapshot\n"
        "🎯 /calibrate POLY_PRICE — tune the fallback price\n"
        "♻️ /resetcal — clear the calibration\n"
        f"ℹ️ /help — how it works"
    )


async def subscribe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    ALERT_CHAT_IDS.add(chat_id)
    save_subscribers()
    next_secs = int(_seconds_to_close())
    await update.message.reply_text(
        f"✅ Subscribed! Next window closes in {next_secs//60}m{next_secs%60:02d}s.\n"
        f"I'll message you ~3 min before every window close with a prediction,\n"
        f"plus a 60s confirmation when I'm unsure.\n"
        f"Use /unsubscribe to stop."
    )


async def unsubscribe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    ALERT_CHAT_IDS.discard(update.effective_chat.id)
    save_subscribers()
    await update.message.reply_text("🔕 Unsubscribed.")


async def price_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        s = await _snapshot_async()
        secs = int(_seconds_to_close())
        await update.message.reply_text(
            f"₿ <b>${s['price']:,.2f}</b>\n"
            f"Reference: ${s['open_price']:,.2f}\n"
            f"Delta: {s['delta']:+.4f}%\n"
            f"Window closes in {secs//60}m{secs%60:02d}s\n"
            f"\n{_source_line(s)}",
            parse_mode="HTML",
        )
    except Exception:
        await update.message.reply_text("⚠️ Error fetching data.")


async def calibrate_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """/calibrate <Polymarket's displayed live price> — records the residual
    bias vs our composite (EMA). Only used when the ws is down."""
    global _calib_bps
    if not context.args:
        await update.message.reply_text(
            "Usage: /calibrate 123456.78\n"
            "Paste the exact live BTC price shown on the Polymarket game "
            "at the moment you send it. Only applied to the fallback price."
        )
        return
    try:
        observed = float(context.args[0].replace(",", "").replace("$", ""))
    except ValueError:
        await update.message.reply_text("Couldn't parse that price.")
        return
    try:
        raw = await asyncio.to_thread(_current_raw_composite)
    except Exception:
        await update.message.reply_text("⚠️ Couldn't fetch composite.")
        return
    diff_bps = (observed - raw) / raw * 10_000.0
    if abs(diff_bps) > 50:  # >0.5% = stale paste or typo
        await update.message.reply_text(
            f"That's {diff_bps:+.1f} bps ({observed - raw:+,.2f}$) off my composite — "
            f"too much for calibration. Send it again closer to real time."
        )
        return
    if _calib_bps is None:
        _load_calib()
    _calib_bps = 0.5 * _calib_bps + 0.5 * diff_bps
    try:
        with open(CALIB_FILE, "w") as f:
            f.write(str(_calib_bps))
    except Exception as e:
        logger.warning(f"Couldn't save calibration: {e}")
    await update.message.reply_text(
        f"🎯 Calibrated. Offset now {_calib_bps:+.2f} bps "
        f"(≈{raw * _calib_bps / 10_000:+.2f}$ at current price).\n"
        f"(Only applied when the live websocket is unavailable.)"
    )


async def resetcal_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global _calib_bps
    _calib_bps = 0.0
    try:
        with open(CALIB_FILE, "w") as f:
            f.write("0")
    except Exception:
        pass
    await update.message.reply_text("♻️ Calibration reset to 0.")


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 <b>How I work:</b>\n"
        "Every 5-minute Polymarket BTC window:\n"
        "1️⃣ ~3 min before close → I send a prediction "
        "(UP/DOWN/SKIP with confidence)\n"
        "2️⃣ If unsure → 60s before close I confirm or flag a flip 🚨\n\n"
        "Price source priority:\n"
        "① <b>Polymarket live websocket v2</b> (falls back to their live-data "
        "socket automatically) — tick-for-tick identical to the game page's "
        "displayed price (chainlink 60s TWAP)\n"
        "② Direct BRTI endpoint (if configured)\n"
        "③ Volume-weighted 7-venue composite (optionally /calibrate'd)\n\n"
        "<i>Not financial advice.</i>",
        parse_mode="HTML",
    )


# =====================================================================
# SUBSCRIBER PERSISTENCE (survives restarts)
# =====================================================================

SUBSCRIBERS_FILE = "subscribers.txt"

def save_subscribers():
    with open(SUBSCRIBERS_FILE, "w") as f:
        f.write("\n".join(str(c) for c in ALERT_CHAT_IDS))

def load_subscribers():
    try:
        with open(SUBSCRIBERS_FILE) as f:
            for line in f:
                line = line.strip()
                if line:
                    ALERT_CHAT_IDS.add(int(line))
    except FileNotFoundError:
        pass


# =====================================================================
# MAIN
# =====================================================================

def main():
    _load_calib()
    _start_ws_keeper()   # v2 websocket + watchdog + fallback host
    load_subscribers()
    app = Application.builder().token(TELEGRAM_BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("subscribe", subscribe))
    app.add_handler(CommandHandler("unsubscribe", unsubscribe))
    app.add_handler(CommandHandler("price", price_cmd))
    app.add_handler(CommandHandler("calibrate", calibrate_cmd))
    app.add_handler(CommandHandler("resetcal", resetcal_cmd))
    app.add_handler(CommandHandler("help", help_cmd))

    schedule_polymarket(app)

    logger.info("Bot is running...")
    app.run_polling()


if __name__ == "__main__":
    main()
