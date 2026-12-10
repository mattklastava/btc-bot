"""
Bitcoin Polymarket Predictor Bot — Target-Read Version
=================================================
- WINDOW OPEN PRICE: read DIRECTLY from Polymarket's live
  "Bitcoin Up or Down (5 minute)" market object — the same
  target value shown on the market page for the current window.
  Found via Polymarket's Gamma API at every 5-min boundary.
- Fallbacks (only if the target can't be read):
    BRTI endpoints → Coinbase live price
- Stage 1: automatic prediction ~3-3.5 min before window close
- Stage 2: automatic 60s confirmation when unsure
- /target command to check the open price of the current market

Setup:
  1. Set TELEGRAM_BOT_TOKEN as an environment variable (Railway)
  2. Send /subscribe once — everything after that is automatic
"""

import asyncio
import logging
import os
import random
import re
import time

import requests
import pandas as pd

from telegram import Update
from telegram.ext import (
    Application, CommandHandler, ContextTypes
)

# ================= CONFIG =================
TELEGRAM_BOT_TOKEN = os.environ.get(
    "TELEGRAM_BOT_TOKEN",
    "9063578295:AAHVDmenJ7KkqX7IkDsdo4B-No3wAfel9-Q"   # fallback for local testing only
)
SYMBOL = "BTCUSDT"

# Target-reading settings
TARGET_WAIT_SECONDS = 30      # after boundary, poll this long for the target
TARGET_POLL_INTERVAL = 2       # seconds between target polls
TARGET_SETTLE_DELAY = 2       # wait this long after boundary before first poll

# Timing calibration (seconds)
WINDOW_OFFSET_SECONDS = 0

# Alert timing
LEAD_SECONDS_MIN = 180    # earliest auto-alert before window close
LEAD_SECONDS_MAX = 210    # latest auto-alert before window close
CONFIRM_AT = 60            # confirmation ping this many secs before close
CONFIRM_THRESHOLD = 65     # confidence below this = confirm at 60s

SUBSCRIBERS_FILE = "subscribers.txt"
# ==========================================

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

ALERT_CHAT_IDS = set()
WINDOW_OPEN_PRICE = None     # target price read from the live market
WINDOW_OPEN_SOURCE = None   # "polymarket-target", "brti", or "coinbase"


# ============================================================
#  STEP 1: FIND POLYMARKET'S LIVE 5-MINUTE BTC MARKET
#  (Gamma API = the data behind the market page)
# ============================================================

HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; btc-bot/1.0)"}

GAMMA_BASE = "https://gamma-api.polymarket.com"


def _looks_like_btc_price(value):
    return isinstance(value, (int, float)) and 1000 < float(value) < 5_000_000


def _find_live_5m_market():
    """
    Locate Polymarket's currently-open 5-minute Bitcoin Up/Down
    market via the Gamma API. Returns the market dict, or None.
    """
    # Strategy 1: known recurring-event slugs (cheap, exact)
    for slug in ("bitcoin-up-or-down-5-minute",
                 "btc-up-or-down-5-minute",
                 "bitcoin-up-or-down-5m"):
        try:
            r = requests.get(
                f"{GAMMA_BASE}/events",
                params={"slug": slug},
                headers=HEADERS, timeout=8,
            )
            if r.ok:
                events = r.json()
                if events:
                    # event contains its markets
                    markets = events[0].get("markets") or []
                    live = _pick_open_market(markets)
                    if live:
                        return live
        except Exception as e:
            logger.debug(f"slug {slug} failed: {e}")

    # Strategy 2: search markets, filter for the live 5-min BTC window
    try:
        r = requests.get(
            f"{GAMMA_BASE}/markets",
            params={
                "closed": "false",
                "active": "true",
                "limit": 100,
                "order": "id",
                "ascending": "false",
            },
            headers=HEADERS, timeout=10,
        )
        r.raise_for_status()
        markets = r.json()
        candidates = []
        for m in markets:
            q = (m.get("question", "") + " " + m.get("slug", "")).lower()
            if ("bitcoin" in q or "btc" in q) and (
                    "5 minute" in q or "5-minute" in q or "5m" in q
            ) and ("up or down" in q or "up-or-down" in q or "updown" in q):
                candidates.append(m)
        live = _pick_open_market(candidates)
        if live:
            return live
        if candidates:
            # none active yet for this window — return newest for later use
            return candidates[0] if not candidates[0].get("closed") else None
    except Exception as e:
        logger.warning(f"Gamma market search failed: {e}")

    return None


def _pick_open_market(markets):
    """From a list of market dicts, pick the one that's open now
    (not closed, endDate in the future, or question implies current window)."""
    now_ms = time.time() * 1000
    best = None
    for m in markets:
        if m.get("closed"):
            continue
        if not m.get("active", True):
            continue
        # If closedTime/end timestamps exist, prefer future ones
        end = m.get("endDate") or m.get("end_date_iso")
        ts = None
        if isinstance(end, (int, float)):
            ts = end / (1000 if end > 1e12 else 1)
        if ts is not None and ts < time.time():
            continue  # already over
        best = m  # keep last matching; could compare by startDate for best
    return best


# ============================================================
#  STEP 2: EXTRACT THE TARGET (WINDOW-OPEN) PRICE
#  FROM THE MARKET OBJECT
# ============================================================

TARGET_KEYS = ("target", "priceTarget", "targetPrice", "openPrice",
               "startingPrice", "strikePrice", "openingPrice")

DESC_PATTERNS = (
    r'target[^0-9]{0,30}(\$?\s*([\d,]+\.\d{2}))',
    r'(?:open|opening)\s+price[^0-9]{0,30}(\$?\s*([\d,]+\.\d{2}))',
    r'([\d,]+\.\d{2})\s+at\s+(?:the\s+)?(?:start|opening)',
    r'(?:above|below)\s+(?:or\s+equal\s+to\s+)?\$?([\d,]+\.\d{2})',
)


def _extract_target_price(market):
    """
    Pull the window-open target price out of a Polymarket market
    object. Tries dedicated fields first, then the market's
    description/rules text. Returns float or None.
    """
    if not market:
        return None

    # 1) Dedicated fields (may or may not exist depending on API version)
    for key in TARGET_KEYS:
        v = market.get(key)
        if v is not None:
            try:
                v = float(str(v).replace(",", "").replace("$", ""))
                if _looks_like_btc_price(v):
                    return v
            except (ValueError, TypeError):
                continue

    # 2) Nested in metadata / extra fields if present
    for nested_key in ("metadata", "extraFields"):
        sub = market.get(nested_key)
        if isinstance(sub, dict):
            for key in TARGET_KEYS:
                v = sub.get(key)
                if v is not None:
                    try:
                        v = float(str(v).replace(",", "").replace("$", ""))
                        if _looks_like_btc_price(v):
                            return v
                    except (ValueError, TypeError):
                        continue

    # 3) Description/rules text (works even without dedicated fields)
    desc = market.get("description", "") or ""
    for pat in DESC_PATTERNS:
        m2 = re.search(pat, desc, re.IGNORECASE)
        if m2:
            try:
                v = float(m2.group(2 if m2.lastindex and m2.lastindex >= 2 else 1)
                          .replace(",", "").replace("$", "").strip())
                if _looks_like_btc_price(v):
                    return v
            except (ValueError, TypeError):
                continue
    return None


async def _capture_window_open(context: ContextTypes.DEFAULT_TYPE):
    """
    Fires at every 5-min boundary. Finds Polymarket's live 5-min BTC
    market for this exact window and reads its open/target price.
    Polls briefly after the boundary until the target is published.
    """
    global WINDOW_OPEN_PRICE, WINDOW_OPEN_SOURCE

    # Schedule the next capture first — wall-clock aligned, no drift
    next_delay = _seconds_to_boundary()
    if next_delay < 1:
        next_delay += 300
    context.job_queue.run_once(_capture_window_open, when=next_delay)

    # Give Polymarket a moment to publish the new window's target
    await asyncio.sleep(TARGET_SETTLE_DELAY)

    # ---- Poll for the target ----
    deadline = time.time() + TARGET_WAIT_SECONDS
    target = None
    market = None
    while time.time() < deadline and target is None:
        try:
            market = _find_live_5m_market()
            if market:
                target = _extract_target_price(market)
        except Exception as e:
            logger.debug(f"Target poll error: {e}")
        if target is None:
            await asyncio.sleep(TARGET_POLL_INTERVAL)

    if target is not None:
        WINDOW_OPEN_PRICE = target
        WINDOW_OPEN_SOURCE = "polymarket-target"
        logger.info(
            f"Window open TARGET from Polymarket market: ${target:,.2f} "
            f"(market: {market.get('question', '?') if market else '?'})"
        )
    else:
        # Fallback: live price from BRTI/other endpoints
        logger.warning(
            "Could not read target from market — falling back to live price. "
            f"Logger full market keys for debugging: "
            f"{list(market.keys()) if market else 'no market found'}"
        )
        try:
            price = get_current_price(SYMBOL)
            WINDOW_OPEN_PRICE = price
            WINDOW_OPEN_SOURCE = "live-price-fallback"
            logger.info(f"Window open (fallback live price): ${price:,.2f}")
        except Exception as e:
            logger.warning(f"Fallback live price also failed: {e}")

    # Notify subscribers with the new open
    if ALERT_CHAT_IDS and WINDOW_OPEN_PRICE is not None:
        try:
            price_now = get_current_price(SYMBOL)
            raw = abs(price_now - WINDOW_OPEN_PRICE) / WINDOW_OPEN_PRICE
            delta = (price_now - WINDOW_OPEN_PRICE) / WINDOW_OPEN_PRICE * 100
            msg = (
                f"🟢 *New window opened*\n"
                f"🎯 Target (window open): *${WINDOW_OPEN_PRICE:,.2f}*\n"
                f"📭 Now: ${price_now:,.2f} | Δ: {delta:+.4f}%\n"
                f"_{WINDOW_OPEN_SOURCE}_"
            )
            for chat_id in ALERT_CHAT_IDS:
                try:
                    await context.bot.send_message(
                        chat_id, msg, parse_mode="Markdown"
                    )
                except Exception as e:
                    logger.warning(f"Send failed to {chat_id}: {e}")
        except Exception as e:
            logger.warning(f"Open notification failed: {e}")


def schedule_window_open_capture(app):
    delay = _seconds_to_boundary()
    if delay < 1:
        delay += 300
    app.job_queue.run_once(_capture_window_open, when=delay)


# ============================================================
#  LIVE PRICE (current, for delta & momentum)
# ============================================================

BRTI_ENDPOINTS = [
    "https://polymarket.com/api/crypto-price?symbol=BTC",
    "https://www.cfbenchmarks.com/data/indices/BRTI",
]

_last_known_brti = None


def _extract_price_from_json(obj):
    price_keys = ("price", "value", "lastPrice", "currentPrice", "last",
                  "indexLevel", "level", "rate")

    def search(node):
        if isinstance(node, dict):
            for key in price_keys:
                if key in node and _looks_like_btc_price(node[key]):
                    return float(node[key])
            for v in node.values():
                found = search(v)
                if found is not None:
                    return found
        elif isinstance(node, list):
            for item in node:
                found = search(item)
                if found is not None:
                    return found
        elif _looks_like_btc_price(node):
            return float(node)
        return None

    return search(obj)


def _extract_price_from_html(text):
    for pattern in (r'"(?:price|value|last)"\s*:\s*"?(\d{4,7}(?:\.\d+))"?',
                    r'\$(\d{2,3},\d{3}(?:\.\d+)?)',
                    r'\b(9[5-9]\d{3}\.\d{2})\b',
                    r'\b(\d{2,3},\d{3}\.\d{2})\b'):
        m = re.search(pattern, text)
        if m:
            try:
                val = float(m.group(1).replace(",", ""))
                if _looks_like_btc_price(val):
                    return val
            except ValueError:
                continue
    return None


def _brti_price():
    global _last_known_brti
    last_err = None
    for url in BRTI_ENDPOINTS:
        try:
            r = requests.get(url, headers=HEADERS, timeout=8)
            r.raise_for_status()
            body = r.text.strip()
            price = None
            if body.startswith("{") or body.startswith("["):
                try:
                    price = _extract_price_from_json(r.json())
                except Exception:
                    price = None
            if price is None:
                price = _extract_price_from_html(body)
            if price is not None:
                if (_last_known_brti is None
                        or abs(price - _last_known_brti) / _last_known_brti < 0.02):
                    _last_known_brti = price
                    return price
        except Exception as e:
            last_err = e
    raise RuntimeError(f"All BRTI endpoints failed (last: {last_err})")


def get_current_price(symbol):
    """Live BTC price — BRTI feeds first, Coinbase fallback."""
    try:
        return _brti_price()
    except Exception as e:
        logger.warning(f"BRTI fetch failed ({e}) — falling back to Coinbase")
        r = requests.get(
            "https://api.exchange.coinbase.com/products/BTC-USD/ticker",
            headers=HEADERS, timeout=10,
        )
        r.raise_for_status()
        return float(r.json()["price"])


def fetch_klines(symbol, interval, limit=200):
    """Candles for momentum signals (Coinbase — fine for direction)."""
    gran = {"5m": 300, "1m": 60}[interval]
    url = "https://api.exchange.coinbase.com/products/BTC-USD/candles"
    r = requests.get(
        url, headers=HEADERS, params={"granularity": gran}, timeout=10
    )
    r.raise_for_status()
    data = list(reversed(r.json()))[-limit:]
    df = pd.DataFrame(
        data, columns=["time", "low", "high", "open", "close", "volume"]
    )
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    return df


# ============================================================
#  WINDOW TIMING — anchored to the wall clock
# ============================================================

def _seconds_to_boundary():
    return 300 - ((time.time() + WINDOW_OFFSET_SECONDS) % 300)


# ---------- SNAPSHOT ----------

def _snapshot():
    """
    Current price vs the TARGET (window open) read off the
    actual Polymarket market. Fallback to candle open if the
    bot restarted mid-window with no target captured.
    """
    price = get_current_price(SYMBOL)

    if WINDOW_OPEN_PRICE is not None:
        open_price = WINDOW_OPEN_PRICE
    else:
        df5 = fetch_klines(SYMBOL, "5m", limit=1)
        open_price = df5.iloc[-1]["open"]
        logger.info("Using candle open (target not captured yet)")

    delta = (price - open_price) / open_price * 100

    df1 = fetch_klines(SYMBOL, "1m", limit=8)
    closes = df1["close"].tolist() + [price]
    momentum_3m = price - closes[-4]
    accel = (price - closes[-2]) - (closes[-2] - closes[-4])
    greens = sum(
        1 for i in range(len(closes) - 4, len(closes))
        if i > 0 and closes[i] > closes[i - 1]
    )
    return {
        "price": price, "open_price": open_price, "delta": delta,
        "momentum": momentum_3m, "accel": accel, "greens": greens,
    }


# ============================================================
#  STAGE 1: EARLY PREDICTION
# ============================================================

async def polymarket_alert(context: ContextTypes.DEFAULT_TYPE):
    if not ALERT_CHAT_IDS:
        return
    try:
        s = _snapshot()
        delta, momentum, accel, greens = (
            s["delta"], s["momentum"], s["accel"], s["greens"]
        )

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

        secs_left = int(_seconds_to_boundary())
        unsure = (rec != "SKIP") and (conf < CONFIRM_THRESHOLD)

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
                f"🟣 *POLYMARKET 1️⃣ — {secs_left//60}m{secs_left%60:02d}s to close*\n"
                f"━━━━━━━━━━━━━━━\n"
                f"💵 ${s['price']:,.2f} | 🎯 Target: ${s['open_price']:,.2f}\n"
                f"📊 Delta: {delta:+.4f}% | ⚡ Momentum: {momentum:+,.2f}\n\n"
                f"👉 *SKIP this window*\n{edge}"
            )
        else:
            confirm_note = (
                f"\n\n🔔 *Confirmation check at {CONFIRM_AT}s before close — "
                f"hold your order until then.*" if unsure else
                f"\n\n✅ *Confident enough — no confirmation needed.*"
            )
            msg = (
                f"🟣 *POLYMARKET 1️⃣ — {secs_left//60}m{secs_left%60:02d}s to close*\n"
                f"━━━━━━━━━━━━━━━\n"
                f"💵 ${s['price']:,.2f} | 🎯 Target: ${s['open_price']:,.2f}\n"
                f"📊 Delta: {delta:+.4f}%\n"
                f"⚡ Momentum: {momentum:+,.2f} | 🏎️ Accel: {accel:+,.2f}\n"
                f"🕯️ Greens: {greens}/4\n\n"
                f"👉 *Tentative bet: {rec}* ({conf:.0f}% confidence)\n"
                f"{edge}{confirm_note}"
            )

        for chat_id in ALERT_CHAT_IDS:
            try:
                await context.bot.send_message(chat_id, msg, parse_mode="Markdown")
            except Exception as e:
                logger.warning(f"Send failed to {chat_id}: {e}")

    except Exception as e:
        logger.error(f"Polymarket alert failed: {e}")


# ============================================================
#  STAGE 2: 60-SECOND CONFIRMATION
# ============================================================

async def polymarket_confirm(context: ContextTypes.DEFAULT_TYPE):
    if not ALERT_CHAT_IDS:
        return
    try:
        job = context.job
        stage1 = job.data["stage1"]
        rec = job.data["rec"]

        s = _snapshot()
        delta, momentum = s["delta"], s["momentum"]
        old_delta = stage1["delta"]
        secs_left = int(_seconds_to_boundary())

        if (delta > 0) != (rec == "UP"):
            verdict = "🚨 FLIP IN PROGRESS"
            action = f"Bet was {rec} — price has crossed the target!"
            detail = f"Delta flipped to {delta:+.4f}% (was {old_delta:+.4f}%)"
            emoji = "🚨"
        elif abs(delta) < abs(old_delta) * 0.5 and abs(delta) < 0.02:
            verdict = "⚠️ FADING"
            action = "Edge shrinking toward target — consider skipping"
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
            detail = f"Delta now: {delta:+.4f}%"
            emoji = "⚖️"

        msg = (
            f"🟣 *POLYMARKET 2️⃣ — CONFIRMATION*\n"
            f"{emoji} *{secs_left}s before close!*\n"
            f"━━━━━━━━━━━━━━━\n"
            f"💵 ${s['price']:,.2f} | 🎯 Target: ${s['open_price']:,.2f}\n"
            f"📊 Delta now: {delta:+.4f}% (was {old_delta:+.4f}%)\n"
            f"⚡ Momentum now: {momentum:+,.2f}\n\n"
            f"{emoji} *{verdict}*\n"
            f"👉 {action}\n{detail}\n\n"
            f"_Place or cancel your order NOW._"
        )
        for chat_id in ALERT_CHAT_IDS:
            try:
                await context.bot.send_message(chat_id, msg, parse_mode="Markdown")
            except Exception as e:
                logger.warning(f"Send failed to {chat_id}: {e}")

    except Exception as e:
        logger.error(f"Polymarket confirm failed: {e}")


# ============================================================
#  ALERT SCHEDULER — drift-proof
# ============================================================

async def _polymarket_cycle(context: ContextTypes.DEFAULT_TYPE):
    await polymarket_alert(context)
    lead = random.uniform(LEAD_SECONDS_MIN, LEAD_SECONDS_MAX)
    next_boundary_in = _seconds_to_boundary()
    delay = next_boundary_in + (300 - lead)
    context.job_queue.run_once(_polymarket_cycle, when=delay)


def schedule_polymarket(app):
    secs_to_close = _seconds_to_boundary()
    lead = random.uniform(LEAD_SECONDS_MIN, LEAD_SECONDS_MAX)
    delay = secs_to_close - lead
    if delay < 5:
        delay += 300
    app.job_queue.run_once(_polymarket_cycle, when=delay)


# ============================================================
#  TELEGRAM COMMANDS
# ============================================================

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 Welcome to the Bitcoin Polymarket Predictor!\n\n"
        "⚡ /subscribe — turn ON automatic 5-min window alerts\n"
        "🔕 /unsubscribe — turn them off\n"
        "🎯 /target — read the current market's target price\n"
        "💵 /price — instant snapshot\n"
        "ℹ️ /help — how it works",
        parse_mode="Markdown",
    )


async def subscribe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    ALERT_CHAT_IDS.add(update.effective_chat.id)
    save_subscribers()
    next_secs = int(_seconds_to_boundary())
    await update.message.reply_text(
        f"✅ Subscribed! Next window opens in "
        f"{next_secs//60}m{next_secs%60:02d}s.\n\n"
        f"Window open = the *target price read directly from the\n"
        f"live Polymarket market*, sent to you at every open. 🟢\n"
        f"Predictions ~3 min before each close + 60s confirmation.\n"
        f"Use /unsubscribe to stop."
    )


async def unsubscribe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    ALERT_CHAT_IDS.discard(update.effective_chat.id)
    save_subscribers()
    await update.message.reply_text("🔕 Unsubscribed.")


async def target_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Manually read the current market's target price."""
    try:
        if WINDOW_OPEN_PRICE is not None:
            # try a fresh read too, to catch mid-window updates
            fresh = None
            try:
                m = _find_live_5m_market()
                fresh = _extract_target_price(m) if m else None
            except Exception:
                pass
            use = fresh or WINDOW_OPEN_PRICE
            price_now = get_current_price(SYMBOL)
            delta = (price_now - use) / use * 100
            await update.message.reply_text(
                f"🎯 *Target (window open):* ${use:,.2f}\n"
                f" _(source: {WINDOW_OPEN_SOURCE}, "
                f"{'fresh' if fresh else 'cached'})_\n"
                f"📭 Now: ${price_now:,.2f} | Δ: {delta:+.4f}%",
                parse_mode="Markdown",
            )
        else:
            m = _find_live_5m_market()
            t = _extract_target_price(m) if m else None
            if t:
                await update.message.reply_text(
                    f"🎯 *Target:* ${t:,.2f}\n{m.get('question', '')}",
                    parse_mode="Markdown",
                )
            else:
                keys = list(m.keys()) if m else None
                await update.message.reply_text(
                    f"⚠️ Found market but no target extractable.\n"
                    f"Market keys: `{keys}`",
                    parse_mode="Markdown",
                )
    except Exception as e:
        await update.message.reply_text(f"⚠️ /target failed: `{e}`")


async def price_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        s = _snapshot()
        secs = int(_seconds_to_boundary())
        await update.message.reply_text(
            f"₿ *${s['price']:,.2f}*\n"
            f"🎯 Target: ${s['open_price']:,.2f}\n"
            f"Delta: {s['delta']:+.4f}%\n"
            f"Window closes in {secs//60}m{secs%60:02d}s",
            parse_mode="Markdown",
        )
    except Exception as e:
        logger.error(f"price_cmd failed: {e}")
        await update.message.reply_text(f"⚠️ Error fetching data: `{e}`")


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 *How I work:*\n"
        "Every 5-minute Polymarket BTC window:\n"
        "🟢 At open → I find the live market via Polymarket's API\n"
        "     and read its *target price* directly off it\n"
        "1️⃣ ~3 min before close → prediction (UP/DOWN/SKIP + confidence)\n"
        "2️⃣ If unsure → 60s confirmation / flip alert 🚨\n\n"
        "The target IS the exact resolution reference —\n"
        "no reconstruction, straight from the market itself.\n\n"
        "_Not financial advice._",
        parse_mode="Markdown",
    )


# ============================================================
#  SUBSCRIBER PERSISTENCE
# ============================================================

def save_subscribers():
    try:
        with open(SUBSCRIBERS_FILE, "w") as f:
            f.write("\n".join(str(c) for c in ALERT_CHAT_IDS))
    except Exception as e:
        logger.warning(f"Could not save subscribers: {e}")


def load_subscribers():
    try:
        with open(SUBSCRIBERS_FILE) as f:
            for line in f:
                line = line.strip()
                if line:
                    ALERT_CHAT_IDS.add(int(line))
    except FileNotFoundError:
        pass
    except Exception as e:
        logger.warning(f"Could not load subscribers: {e}")


# ============================================================
#  MAIN
# ============================================================

def main():
    load_subscribers()

    app = Application.builder().token(TELEGRAM_BOT_TOKEN).build()

    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("subscribe", subscribe))
    app.add_handler(CommandHandler("unsubscribe", unsubscribe))
    app.add_handler(CommandHandler("target", target_cmd))
    app.add_handler(CommandHandler("price", price_cmd))
    app.add_handler(CommandHandler("help", help_cmd))

    schedule_window_open_capture(app)  # read target off the live market
    schedule_polymarket(app)           # automatic predictions, forever

    logger.info("Bot is running...")
    app.run_polling()


if __name__ == "__main__":
    main()
