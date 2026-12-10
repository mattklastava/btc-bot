"""
Bitcoin Polymarket Predictor Bot
- /subscribe once → automatic 2-stage Polymarket alerts, forever
"""

import logging
import time
import random
from datetime import datetime, timezone, timedelta

import requests
import pandas as pd
import ta

from telegram import Update
from telegram.ext import (
    Application, CommandHandler, ContextTypes
)

# ================= CONFIG — EDIT THESE =================
TELEGRAM_BOT_TOKEN = "9063578295:AAHVDmenJ7KkqX7IkDsdo4B-No3wAfel9-Q"
SYMBOL = "BTCUSDT"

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

def fetch_klines(symbol: str, interval: str, limit: int = 200) -> pd.DataFrame:
    url = "https://api.binance.com/api/v3/klines"
    params = {"symbol": symbol, "interval": interval, "limit": limit}
    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    data = r.json()
    df = pd.DataFrame(data, columns=[
        "open_time", "open", "high", "low", "close", "volume",
        "close_time", "qav", "trades", "tbb", "tbq", "ignore"
    ])
    for col in ("open", "high", "low", "close"):
        df[col] = df[col].astype(float)
    return df


def get_current_price(symbol: str) -> float:
    url = f"https://api.binance.com/api/v3/ticker/price?symbol={symbol}"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    return float(r.json()["price"])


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
    }


def _seconds_to_close():
    return (300 - (time.time() % 300)) % 300


# ---------- STAGE 1: EARLY PREDICTION ----------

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


# ---------- STAGE 2: 60s CONFIRMATION ----------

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


# ---------- SELF-PERPETUATING SCHEDULER ----------

async def _polymarket_cycle(context: ContextTypes.DEFAULT_TYPE):
    await polymarket_alert(context)
    context.job_queue.run_once(_polymarket_cycle, when=300)
    # NOTE: subscribers list resets if bot restarts —
    # we persist via /subscribe command below


def schedule_polymarket(app):
    secs_to_close = _seconds_to_close()
    lead = random.uniform(LEAD_SECONDS_MIN, LEAD_SECONDS_MAX)
    delay = secs_to_close - lead
    if delay < 0:
        delay += 300
    if delay < 5:
        delay += 300
    app.job_queue.run_once(_polymarket_cycle, when=delay)


# ---------- TELEGRAM COMMANDS ----------

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "👋 Welcome to the Bitcoin Polymarket Predictor!\n\n"
        "⚡ /subscribe — turn ON automatic 5-min window alerts\n"
        "🔕 /unsubscribe — turn them off\n"
        f"💵 /price — instant BTC snapshot\n"
        f"ℹ️ /help — how it works",
        parse_mode="Markdown",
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
        s = _snapshot()
        secs = int(_seconds_to_close())
        await update.message.reply_text(
            f"₿ *${s['price']:,.2f}*\n"
            f"Window open: ${s['open_price']:,.2f}\n"
            f"Delta: {s['delta']:+.4f}%\n"
            f"Window closes in {secs//60}m{secs%60:02d}s",
            parse_mode="Markdown",
        )
    except Exception:
        await update.message.reply_text("⚠️ Error fetching data.")


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "🤖 *How I work:*\n"
        "Every 5-minute Polymarket BTC window:\n"
        "1️⃣ ~3 min before close → I send a prediction "
        "(UP/DOWN/SKIP with confidence)\n"
        "2️⃣ If unsure → 60s before close I confirm or flag a flip 🚨\n\n"
        "Based on live BTC price vs. the window's open, momentum,\n"
        "acceleration and candle structure (Binance data).\n\n"
        "_Not financial advice._",
        parse_mode="Markdown",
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
