"""
Bitcoin Polymarket Predictor Bot
- /subscribe once → automatic 2-stage Polymarket alerts, forever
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
# NOTE: the hardcoded token below was exposed publicly — revoke it via
# @BotFather (/revoke) and set the TELEGRAM_BOT_TOKEN env var instead.
TELEGRAM_BOT_TOKEN = os.environ.get(
    "TELEGRAM_BOT_TOKEN", "9063578295:AAHVDmenJ7KkqX7IkDsdo4B-No3wAfel9-Q"
)
SYMBOL = "BTCUSDT"

# Polymarket alert timing
LEAD_SECONDS_MIN = 180    # earliest auto-alert before window close
LEAD_SECONDS_MAX = 210    # latest auto-alert before window close
CONFIRM_AT = 60           # confirmation ping this many secs before close
CONFIRM_THRESHOLD = 65    # confidence below this = second-guess at 60s

# On a proxy (non-Binance) price source, skip bets when delta is this tight,
# since proxy prices can differ from Polymarket's resolution feed by a few bps.
PROXY_SKIP_DELTA = 0.05
# ======================================================

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

ALERT_CHAT_IDS = set()

# ---------- DATA FETCHING (multi-source with fallback) ----------

HEADERS = {"User-Agent": "Mozilla/5.0"}

# Binance public market-data mirror — identical data to api.binance.com,
# but NOT geo-blocked (api.binance.com returns 451 on US/cloud IPs,
# e.g. Railway). Polymarket's BTC up/down markets resolve against
# Binance BTCUSDT, so we want this as primary.
BINANCE_BASE = "https://data-api.binance.vision"

# Priority order of data sources.
# "binance" = resolution source (matches Polymarket). Others are proxies.
SOURCES = ["binance", "coinbase", "kraken"]
_active_source = None  # set after first success; avoids retrying dead sources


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
    # Coinbase candles: 300 = 5min granularity, 60 = 1min
    gran = {"5m": 300, "1m": 60}[interval]
    product = "BTC-USD"
    url = (
        f"https://api.exchange.coinbase.com/products/{product}/candles"
        f"?granularity={gran}"
    )
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    # Coinbase returns newest FIRST — reverse it
    data = list(reversed(r.json()))[-limit:]
    df = pd.DataFrame(data, columns=["time", "low", "high", "open", "close", "volume"])
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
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
    return df


def _kraken_price(symbol):
    url = "https://api.kraken.com/0/public/Ticker?pair=XBTUSD"
    r = requests.get(url, timeout=8, headers=HEADERS)
    r.raise_for_status()
    result = r.json()["result"]
    key = list(result.keys())[0]
    return float(result[key]["c"][0])


_SOLVERS = {
    "binance":   (_binance_klines, _binance_price),
    "coinbase":  (_coinbase_klines, _coinbase_price),
    "kraken":    (_kraken_klines, _kraken_price),
}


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


# ---------- SHARED SNAPSHOT FOR POLYMARKET ----------

def _snapshot():
    df5 = fetch_klines(SYMBOL, "5m", limit=1)
    open_price = df5.iloc[-1]["open"]
    price = get_current_price(SYMBOL)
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
        "source": _active_source,
    }


async def _snapshot_async():
    """Run the blocking snapshot fetch in a thread so we never stall
    the event loop (Telegram updates, other commands)."""
    return await asyncio.to_thread(_snapshot)


def _source_line(source):
    if source == "binance":
        return "📡 Source: Binance (matches Polymarket resolution)"
    return (
        f"📡 Source: {str(source).capitalize()} ⚠️ proxy — delta may differ "
        f"from Polymarket's resolution feed (Binance)"
    )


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
        on_binance = (s["source"] == "binance")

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

        # On a proxy price source, don't bet tight windows — proxy pricing
        # can differ from the Binance resolution feed by a few bps.
        if rec != "SKIP" and not on_binance and abs(delta) < PROXY_SKIP_DELTA:
            rec, conf = "SKIP", 50
            edge = "🫤 Too close to call on a proxy price source"

        secs_left = int(_seconds_to_close())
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
                f"🟣 <b>POLYMARKET 1️⃣ — {secs_left//60}m{secs_left%60:02d}s to close</b>\n"
                f"━━━━━━━━━━━━━━━\n"
                f"💵 ${s['price']:,.2f} | Open: ${s['open_price']:,.2f}\n"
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
                f"💵 ${s['price']:,.2f} | Open: ${s['open_price']:,.2f}\n"
                f"📊 Delta: {delta:+.4f}%\n"
                f"⚡ Momentum: {momentum:+,.2f} | 🏎️ Accel: {accel:+,.2f}\n"
                f"🕯️ Greens: {greens}/4\n\n"
                f"👉 <b>Tentative bet: {rec}</b> ({conf:.0f}% confidence)\n"
                f"{edge}{confirm_note}"
            )

        msg += f"\n\n{_source_line(s['source'])}"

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
            f"🟣 <b>POLYMARKET 2️⃣ — CONFIRMATION</b>\n"
            f"{emoji} <b>{secs_left}s before close!</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"💵 ${s['price']:,.2f} | Open: ${s['open_price']:,.2f}\n"
            f"📊 Delta now: {delta:+.4f}% (was {old_delta:+.4f}%)\n"
            f"⚡ Momentum now: {momentum:+,.2f}\n\n"
            f"{emoji} <b>{verdict}</b>\n"
            f"👉 {action}\n{detail}\n\n"
            f"<i>Place or cancel your order NOW.</i>"
        )

        if s["source"] != "binance":
            msg = (
                f"⚠️ <b>NON-RESOLUTION SOURCE — be conservative on close calls</b>\n"
                + msg
            )

        for chat_id in ALERT_CHAT_IDS:
            try:
                await context.bot.send_message(chat_id, msg, parse_mode="HTML")
            except Exception as e:
                logger.warning(f"Send failed to {chat_id}: {e}")

    except Exception as e:
        logger.error(f"Polymarket confirm failed: {e}")


# ---------- SELF-PERPETUATING SCHEDULER (drift-free) ----------

def _next_alert_delay():
    """Seconds until the next alert should fire, re-anchored to the
    wall-clock window boundary every time — no cumulative drift."""
    secs_to_close = _seconds_to_close()
    lead = random.uniform(LEAD_SECONDS_MIN, LEAD_SECONDS_MAX)
    delay = secs_to_close - lead
    if delay < 5:
        # Already inside the lead window for this close (or just past it)
        # → target the next window instead. Same math targets next-close:
        # secs_to_close - lead + 300 == (secs_to_close + 300) - lead.
        delay += 300
    return delay


async def _polymarket_cycle(context: ContextTypes.DEFAULT_TYPE):
    await polymarket_alert(context)
    # Re-anchor to the next window — always recomputed off wall clock,
    # so processing time in this cycle never accumulates as drift.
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
    # Persist so a bot restart doesn't lose subscribers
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
            f"Window open: ${s['open_price']:,.2f}\n"
            f"Delta: {s['delta']:+.4f}%\n"
            f"Window closes in {secs//60}m{secs%60:02d}s\n"
            f"\n{_source_line(s['source'])}",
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
        "Based on live BTC price vs. the window's open, momentum,\n"
        "acceleration and candle structure (Binance data).\n\n"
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
