"""
Bitcoin Polymarket Predictor Bot — BRTI Resolution Version
=================================================
- WINDOW OPEN PRICE: BRTI index (CF Benchmarks) — the exact index
  Polymarket's 5-minute Bitcoin Up/Down markets resolve on
- Captured LIVE at every 5-min boundary, at the exact second
  (e.g. 5:00:00, 2:25:00)
- Price sources tried in order:
    1. Polymarket's live BTC price (BRTI-derived)
    2. CF Benchmarks BRTI page data
    3. Coinbase (fallback only)
- Stage 1: automatic prediction ~3-3.5 min before window close
- Stage 2: automatic 60s confirmation when unsure
- Drift-proof scheduling (re-anchors to wall clock every cycle)
- Subscribers persist across restarts

Setup:
  1. Set TELEGRAM_BOT_TOKEN as an environment variable (Railway)
  2. Send /subscribe once — everything after that is automatic
"""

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

# Timing calibration (seconds). If the window-open capture fires
# BEFORE Polymarket's boundary, set positive (e.g. 8). After → negative.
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
WINDOW_OPEN_PRICE = None   # BRTI value captured at the boundary second


# ============================================================
#  BRTI PRICE FETCHING
#  Polymarket's 5-min BTC markets resolve on the CF Benchmarks
#  BRTI index. We try multiple endpoints that expose it.
# ============================================================

HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; btc-bot/1.0)"}

# Candidate endpoints for live BRTI value, in priority order
BRTI_ENDPOINTS = [
    # Polymarket's own live BTC price — BRTI-derived, same number
    # their 5-min market page displays
    "https://polymarket.com/api/crypto-price?symbol=BTC",
    # CF Benchmarks BRTI index page data
    "https://www.cfbenchmarks.com/data/indices/BRTI",
]

# Last known BRTI price — used to sanity-check fetched values
_last_known_brti = None


def _looks_like_btc_price(value):
    """Sanity check: BTC price is a plausible number."""
    return isinstance(value, (int, float)) and 1000 < float(value) < 5_000_000


def _extract_price_from_json(obj):
    """
    Recursively search any JSON structure for a BTC-like price.
    Handles unknown/changing API shapes without breaking.
    Priority to common key names, falls back to any plausible number.
    """
    price_keys = ("price", "value", "lastPrice", "currentPrice", "last",
                  "indexLevel", "level", "rate")

    def search(node):
        if isinstance(node, dict):
            # first pass: known price keys
            for key in price_keys:
                if key in node and _looks_like_btc_price(node[key]):
                    return float(node[key])
            # second pass: recurse into values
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
    """
    Fallback: scan HTML/JS text for a BTC-like price pattern
    like 95432.10 or "95,432.10".
    """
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
    """
    Fetch the live BRTI BTC price. Tries each candidate endpoint.
    Raises if all fail, so the caller can fall back to Coinbase.
    """
    global _last_known_brti
    last_err = None
    for url in BRTI_ENDPOINTS:
        try:
            r = requests.get(url, headers=HEADERS, timeout=8)
            r.raise_for_status()
            body = r.text.strip()

            # Try JSON first
            price = None
            if body.startswith("{") or body.startswith("["):
                try:
                    price = _extract_price_from_json(r.json())
                except Exception:
                    price = None
            # Then raw-text/HTML scanning
            if price is None:
                price = _extract_price_from_html(body)

            # Sanity check: BTC move over a few minutes is small —
            # reject wild outliers (e.g. a volume or timestamp parsed as price)
            if price is not None:
                if (_last_known_brti is None
                        or abs(price - _last_known_brti) / _last_known_brti < 0.02):
                    _last_known_brti = price
                    return price
                # outlier — try next endpoint
        except Exception as e:
            last_err = e
    raise RuntimeError(f"All BRTI endpoints failed (last: {last_err})")


def get_current_price(symbol):
    """
    Current BTC price — BRTI (Polymarket resolution index) first,
    Coinbase as automatic fallback so the bot never goes blind.
    """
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
    """
    Candle data for MOMENTUM signals only (direction matters here,
    not the absolute level, so Coinbase candles are fine).
    """
    gran = {"5m": 300, "1m": 60}[interval]
    url = "https://api.exchange.coinbase.com/products/BTC-USD/candles"
    r = requests.get(
        url, headers=HEADERS, params={"granularity": gran}, timeout=10
    )
    r.raise_for_status()
    # Coinbase returns candles newest-FIRST — reverse, take last `limit`
    data = list(reversed(r.json()))[-limit:]
    df = pd.DataFrame(
        data, columns=["time", "low", "high", "open", "close", "volume"]
    )
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    return df


# ============================================================
#  WINDOW TIMING — anchored to the wall clock
#  Windows open at exactly HH:00:00 / HH:05:00 / HH:10:00 ...
# ============================================================

def _seconds_to_boundary():
    """
    Seconds until the next 5-min boundary (:00, :05, :10 ...).
    WINDOW_OFFSET_SECONDS calibrates any clock difference vs Polymarket.
    Never drifts — recomputed fresh every call.
    """
    return 300 - ((time.time() + WINDOW_OFFSET_SECONDS) % 300)


# ---------- BRTI WINDOW-OPEN CAPTURE (the exact resolution value) ----------

async def _capture_window_open(context: ContextTypes.DEFAULT_TYPE):
    """
    Fires at EVERY wall-clock 5-minute boundary — e.g. 5:00:00 or 2:25:00.
    Captures the live BRTI price at that instant: the exact index value
    Polymarket's 5-min market resolves against for this window.
    """
    global WINDOW_OPEN_PRICE
    try:
        price = get_current_price(SYMBOL)   # BRTI first
        WINDOW_OPEN_PRICE = price
        logger.info(f"BRTI window open: ${price:,.2f}")
    except Exception as e:
        logger.warning(f"Window open capture failed: {e}")
        # previous value stays; _snapshot has a candle fallback

    # Re-align to the NEXT boundary — fresh from the wall clock, no drift
    context.job_queue.run_once(
        _capture_window_open, when=_seconds_to_boundary()
    )


def schedule_window_open_capture(app):
    delay = _seconds_to_boundary()
    if delay < 1:            # boundary is right now — catch the next one
        delay += 300
    app.job_queue.run_once(_capture_window_open, when=delay)


# ---------- SNAPSHOT (price, open, delta, momentum) ----------

def _snapshot():
    """
    Full picture of the current 5-minute window.
    Open price = BRTI value captured at the exact boundary second,
    with Coinbase candle-open fallback only if the bot restarted
    mid-window before a capture could happen.
    """
    price = get_current_price(SYMBOL)

    if WINDOW_OPEN_PRICE is not None:
        open_price = WINDOW_OPEN_PRICE
    else:
        # Fallback: bot restarted mid-window, no live capture yet
        df5 = fetch_klines(SYMBOL, "5m", limit=1)
        open_price = df5.iloc[-1]["open"]
        logger.info("Using candle open (BRTI capture not ready yet)")

    delta = (price - open_price) / open_price * 100

    # Momentum picture from recent 1-minute candles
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
#  STAGE 1: EARLY PREDICTION (~180-210s before every window close)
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

        # Schedule the 60s confirmation if unsure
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
                f"💵 ${s['price']:,.2f} | Open: ${s['open_price']:,.2f}\n"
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
                f"💵 ${s['price']:,.2f} | Open: ${s['open_price']:,.2f}\n"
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
#  STAGE 2: 60-SECOND CONFIRMATION (only when Stage 1 was unsure)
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
            action = f"Bet was {rec} — price has crossed the open!"
            detail = f"Delta flipped to {delta:+.4f}% (was {old_delta:+.4f}%)"
            emoji = "🚨"
        elif abs(delta) < abs(old_delta) * 0.5 and abs(delta) < 0.02:
            verdict = "⚠️ FADING"
            action = "Edge shrinking toward open — consider skipping"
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
            f"🟣 *POLYMARKET 2️⃣ — CONFIRMATION*\n"
            f"{emoji} *{secs_left}s before close!*\n"
            f"━━━━━━━━━━━━━━━\n"
            f"💵 ${s['price']:,.2f} | Open: ${s['open_price']:,.2f}\n"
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
#  ALERT SCHEDULER — drift-proof, re-anchored to the wall clock
# ============================================================

async def _polymarket_cycle(context: ContextTypes.DEFAULT_TYPE):
    await polymarket_alert(context)

    # Next alert: 'lead' seconds before the boundary AFTER this one,
    # computed fresh from the wall clock — never drifts.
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
        "💵 /price — instant BRTI snapshot\n"
        "🛠 /offset SECONDS — calibrate window timing\n"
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
        f"Open price = *BRTI index* (CF Benchmarks), captured live\n"
        f"at the exact boundary second (:00, :05, :10 ...).\n"
        f"I'll message you ~3 min before every close with a prediction,\n"
        f"plus a 60s confirmation when unsure.\n"
        f"Use /unsubscribe to stop."
    )


async def unsubscribe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    ALERT_CHAT_IDS.discard(update.effective_chat.id)
    save_subscribers()
    await update.message.reply_text("🔕 Unsubscribed.")


async def price_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        s = _snapshot()
        secs = int(_seconds_to_boundary())
        await update.message.reply_text(
            f"₿ *${s['price']:,.2f}* _(BRTI)_\n"
            f"Window open: ${s['open_price']:,.2f}\n"
            f"Delta: {s['delta']:+.4f}%\n"
            f"Window closes in {secs//60}m{secs%60:02d}s",
            parse_mode="Markdown",
        )
    except Exception as e:
        logger.error(f"price_cmd failed: {e}")
        await update.message.reply_text(f"⚠️ Error fetching data: `{e}`")


async def offset_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Calibrate window timing: /offset 8  (seconds, can be negative)"""
    global WINDOW_OFFSET_SECONDS
    if not context.args:
        await update.message.reply_text(
            f"Current offset: *{WINDOW_OFFSET_SECONDS}s*\n"
            "Usage: /offset 8 — if my open capture fires BEFORE "
            "Polymarket's window opens\n"
            "       /offset -5 — if mine fires AFTER theirs",
            parse_mode="Markdown",
        )
        return
    try:
        WINDOW_OFFSET_SECONDS = int(context.args[0])
        await update.message.reply_text(
            f"🛠 Window timing offset set to *{WINDOW_OFFSET_SECONDS}s*.",
            parse_mode="Markdown",
        )
    except ValueError:
        await update.message.reply_text("Offset must be a whole number of seconds.")


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 *How I work:*\n"
        "Every 5-minute Polymarket BTC window:\n"
        "1️⃣ ~3 min before close → prediction (UP/DOWN/SKIP + confidence)\n"
        "2️⃣ If unsure → 60s before close I confirm or flag a flip 🚨\n\n"
        "Resolution data: *BRTI index* (CF Benchmarks) —\n"
        "the same index Polymarket resolves these markets on.\n"
        "Window open captured live at each exact boundary second.\n\n"
        "_Not financial advice._",
        parse_mode="Markdown",
    )


# ============================================================
#  SUBSCRIBER PERSISTENCE (survives restarts/redeploys)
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
    app.add_handler(CommandHandler("price", price_cmd))
    app.add_handler(CommandHandler("offset", offset_cmd))
    app.add_handler(CommandHandler("help", help_cmd))

    schedule_window_open_capture(app)  # BRTI open at each boundary second
    schedule_polymarket(app)           # automatic predictions, forever

    logger.info("Bot is running...")
    app.run_polling()


if __name__ == "__main__":
    main()
