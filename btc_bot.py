"""
Bitcoin Polymarket Predictor Bot
- /subscribe once → automatic 2-stage Polymarket alerts, forever
- Target price: CF Benchmarks BRTI (Polymarket's resolution feed).
  Best case: direct BRTI endpoint (auto-detected or captured via dev tools).
  Fallback: midpoint composite of BRTI constituent venues, basis-corrected.
- Binance is kept ONLY as a divergence check (and emergency fallback).
"""

import asyncio
import logging
import os
import random
import time

import requests
import pandas as pd

from telegram import Update
from telegram.ext import (
    Application, CommandHandler, ContextTypes
)

# ================= CONFIG — EDIT THESE =================
TELEGRAM_BOT_TOKEN = os.environ.get(
    "TELEGRAM_BOT_TOKEN", "9063578295:AAHVDmenJ7KkqX7IkDsdo4B-No3wAfel9-Q"
)
SYMBOL = "BTCUSDT"

# Resolution feed the market settles against. Polymarket's BTC up/down
# game resolves on the CF BRTI, so this is the target.
TARGET_SOURCE = "brti"   # only change to "binance" if you trade a
                         # Binance-candle-resolved market instead

# Optional: exact BRTI endpoint. Open https://www.cfbenchmarks.com/data/indices/BRTI
# (or the Polymarket game page), dev tools → Network, find the live-price request,
# paste its URL here. Probed first, before the candidates below.
BRTI_DIRECT_URL = os.environ.get("BRTI_DIRECT_URL", "")

# Candidate direct endpoints, tried in order until one returns a plausible
# BTC price that agrees with the venue composite. The winner is sticky.
BRTI_CANDIDATE_URLS = [
    BRTI_DIRECT_URL,
    "https://polymarket.com/api/crypto-price?symbol=BTC",
    "https://polymarket.com/api/crypto/midpoint?symbol=BTC",
    "https://www.cfbenchmarks.com/api/indices/BRTI",
]

# Constituent venues used for the composite (LMAX has no public API).
BRTI_VENUES = ["coinbase", "kraken", "bitstamp"]

# Strike-style markets: fixed target price (e.g. 104250.50).
# None = measure delta against the 5-min window's open.
FIXED_TARGET_PRICE = None

# On a degraded/proxy source, skip bets when delta is tighter than this (%).
PROXY_SKIP_DELTA = 0.05

# Direct feed must agree with the composite within this fraction (1%).
# Wider disagreement = the "direct" value is garbage → use composite.
DIRECT_COMPOSITE_TOL = 0.01

# Binance↔BRTI divergence thresholds (basis points). Divergence that
# exceeds both the absolute floor AND this multiple of |delta| = flip risk.
DIVERGENCE_ABS_BPS = 4.0
DIVERGENCE_FLIP_RISK = 1.25

# Polymarket alert timing
LEAD_SECONDS_MIN = 180    # earliest auto-alert before window close
LEAD_SECONDS_MAX = 210    # latest auto-alert before window close
CONFIRM_AT = 60           # confirmation ping this many secs before close
CONFIRM_THRESHOLD = 65    # confidence below this = second-guess at 60s
# ======================================================

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

ALERT_CHAT_IDS = set()

# ---------- DATA FETCHING ----------

HEADERS = {"User-Agent": "Mozilla/5.0"}

# Binance public market-data mirror — identical data to api.binance.com,
# but NOT geo-blocked (api.binance.com returns 451 on US/cloud IPs, e.g. Railway).
BINANCE_BASE = "https://data-api.binance.vision"

# Fallback chain if BRTI is completely unavailable.
SOURCES = ["binance", "coinbase", "kraken"]
_active_source = None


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
    # Coinbase returns newest FIRST — reverse it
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
    r = requests.get(url, params=params, timeout=8, headers=HEADERS)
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
    r = requests.get(url, params=params, timeout=8, headers=HEADERS)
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
    """Try a source with retries. kind = 'klines' or 'price'."""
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


# ---------- CF BRTI: DIRECT FEED (auto-detected) ----------

_direct_ok = None  # sticky index into BRTI_CANDIDATE_URLS once one works


def _plausible_btc(v):
    return v is not None and 1000 < v < 1_000_000


def _find_price(obj):
    """Recursive search for a plausible BTC index value in any JSON."""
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
        r = requests.get(url, timeout=4, headers=HEADERS)
        r.raise_for_status()
        try:
            return _find_price(r.json())
        except ValueError:
            return None
    except Exception as e:
        logger.debug(f"BRTI candidate {url} failed: {e}")
        return None


def _brti_direct_price():
    """Try to read the exact published BRTI. Sticky known-good endpoint."""
    global _direct_ok

    if _direct_ok is not None:
        v = _try_url(BRTI_CANDIDATE_URLS[_direct_ok])
        if v:
            return v
        _direct_ok = None  # it stopped working — re-probe next call

    for i, url in enumerate(BRTI_CANDIDATE_URLS):
        v = _try_url(url)
        if v:
            _direct_ok = i
            logger.info(f"BRTI direct endpoint active: {url}")
            return v
    return None


# ---------- CF BRTI: VENUE MIDPOINT COMPOSITE ----------

def _coinbase_mid():
    url = "https://api.exchange.coinbase.com/products/BTC-USD/ticker"
    j = requests.get(url, timeout=8, headers=HEADERS).json()
    return (float(j["bid"]) + float(j["ask"])) / 2


def _kraken_mid():
    url = "https://api.kraken.com/0/public/Ticker?pair=XBTUSD"
    result = requests.get(url, timeout=8, headers=HEADERS).json()["result"]
    key = list(result.keys())[0]
    return (float(result[key]["b"][0]) + float(result[key]["a"][0])) / 2


def _bitstamp_mid():
    url = "https://www.bitstamp.net/api/v2/ticker/btcusd/"
    j = requests.get(url, timeout=8, headers=HEADERS).json()
    return (float(j["bid"]) + float(j["ask"])) / 2


_VENUE_MIDS = {
    "coinbase": _coinbase_mid,
    "kraken": _kraken_mid,
    "bitstamp": _bitstamp_mid,
}


def _venue_mid(venue):
    """Quote midpoint (what BRTI actually aggregates). Falls back to
    last-trade price if the book fetch fails."""
    try:
        return _VENUE_MIDS[venue]()
    except Exception as e:
        logger.warning(f"{venue} midpoint failed ({e}) — using last trade")
        return _SOLVERS[venue][1](SYMBOL)


def _brti_composite_now():
    vals = []
    for venue in BRTI_VENUES:
        try:
            vals.append(_venue_mid(venue))
        except Exception as e:
            logger.warning(f"BRTI venue {venue} failed: {e}")
    if not vals:
        return None
    return sum(vals) / len(vals)


def _brti_live():
    """Live BRTI: direct feed if available and sane, else midpoint composite.
    Returns (price, mode, composite_or_None, direct_or_None)."""
    composite = _brti_composite_now()
    direct = _brti_direct_price()

    if direct is not None:
        if composite is None or abs(direct - composite) / composite <= DIRECT_COMPOSITE_TOL:
            return direct, "BRTI direct", composite, direct
        logger.warning(
            f"BRTI direct {direct:,.2f} implausible vs composite {composite:,.2f} "
            f"— using composite"
        )

    if composite is not None:
        mode = "composite(" + "+".join(v.upper() for v in BRTI_VENUES) + " mid)"
        return composite, mode, composite, None

    raise RuntimeError("no BRTI data available (direct and composite both failed)")


def _brti_composite_parts():
    """Window-open price and 1m close series, averaged across constituent
    venues, timestamp-aligned so candles are truly comparable."""
    now = int(time.time())
    win_start = now - (now % 300)

    open_vals = []
    per_ts = {}  # epoch-second -> [close per venue]
    for venue in BRTI_VENUES:
        tcol = _TIME_COL[venue]
        kfn = _SOLVERS[venue][0]
        try:
            df5 = kfn(SYMBOL, "5m", 2)
            rows = df5[df5[tcol] == win_start]
            if not rows.empty:
                open_vals.append(float(rows.iloc[-1]["open"]))
        except Exception as e:
            logger.warning(f"BRTI venue {venue} 5m klines failed: {e}")
        try:
            df1 = kfn(SYMBOL, "1m", 10)
            for _, row in df1.iterrows():
                per_ts.setdefault(int(row[tcol]), []).append(float(row["close"]))
        except Exception as e:
            logger.warning(f"BRTI venue {venue} 1m klines failed: {e}")

    if not open_vals:
        raise RuntimeError("no venue had the current window's open")
    if len(per_ts) < 3:
        raise RuntimeError("insufficient 1m history across BRTI venues")

    open_price = sum(open_vals) / len(open_vals)
    closes = [
        sum(v) / len(v) for _, v in sorted(per_ts.items())
    ][-8:]
    return open_price, closes


# ---------- SHARED SNAPSHOT ----------

def _finish_snapshot(base, ref_price, price, closes, brti_price, binance_price):
    """Common stats + divergence math."""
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
    open_price, closes = _brti_composite_parts()
    price, mode, composite, direct = _brti_live()

    # Basis correction: if we have the real index, shift the composite-derived
    # window open and candle series onto BRTI levels using the live offset.
    # (Composite venues can trade systematically off the index level; this
    # removes that bias from the open/candles while keeping their shape.)
    if direct is not None and composite is not None:
        offset = direct - composite
        open_price += offset
        closes = [c + offset for c in closes]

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
        price, _, _, _ = _brti_live()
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
    """Run the blocking snapshot fetch in a thread so we never stall
    the event loop (Telegram updates, other commands)."""
    return await asyncio.to_thread(_snapshot)


def _source_line(s):
    line = f"📡 Target: {s['source']}"
    if s.get("divergence_bps") is not None:
        line += (
            f"\n🟣 BRTI ${s['brti_price']:,.2f} | Binance ${s['binance_price']:,.2f}"
            f" (Δ {s['divergence_bps']:+.1f} bps)"
        )
    if not s.get("on_target", True):
        line += "\n⚠️ Proxy — delta may differ from the market's resolution feed"
    return line


def _seconds_to_close():
    return (300 - (time.time() % 300)) % 300


# ---------- STAGE 1: EARLY PREDICTION ----------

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

        # Degraded source + tight delta = no bet
        if rec != "SKIP" and not on_target and abs(delta) < PROXY_SKIP_DELTA:
            rec, conf = "SKIP", 50
            edge = "🫤 Too close to call on a proxy price source"

        # Cross-feed divergence bigger than the delta itself → true coin-flip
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


# ---------- STAGE 2: 60s CONFIRMATION ----------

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


# ---------- SELF-PERPETUATING SCHEDULER (drift-free) ----------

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


# ---------- TELEGRAM COMMANDS ----------

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 Welcome to the Bitcoin Polymarket Predictor!\n\n"
        "⚡ /subscribe — turn ON automatic 5-min window alerts\n"
        "🔕 /unsubscribe — turn them off\n"
        f"💵 /price — instant BTC snapshot\n"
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


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 <b>How I work:</b>\n"
        "Every 5-minute Polymarket BTC window:\n"
        "1️⃣ ~3 min before close → I send a prediction "
        "(UP/DOWN/SKIP with confidence)\n"
        "2️⃣ If unsure → 60s before close I confirm or flag a flip 🚨\n\n"
        "Resolution target: <b>CF BRTI</b> (Polymarket's feed).\n"
        "Best case: direct BRTI endpoint. Fallback: midpoint composite of\n"
        "Coinbase/Kraken/Bitstamp, basis-corrected to the index level.\n"
        "I also track Binance↔BRTI divergence and flag windows where the\n"
        "feeds disagree on direction.\n\n"
        "<i>Not financial advice.</i>",
        parse_mode="HTML",
    )


# ---------- SUBSCRIBER PERSISTENCE (survives restarts) ----------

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


# ---------- MAIN ----------

def main():
    load_subscribers()
    app = Application.builder().token(TELEGRAM_BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("subscribe", subscribe))
    app.add_handler(CommandHandler("unsubscribe", unsubscribe))
    app.add_handler(CommandHandler("price", price_cmd))
    app.add_handler(CommandHandler("help", help_cmd))

    schedule_polymarket(app)  # fully automatic alerts start immediately

    logger.info("Bot is running...")
    app.run_polling()


if __name__ == "__main__":
    main()
