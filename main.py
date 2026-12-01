import os
import json
import time
import statistics
import traceback
from datetime import datetime, timezone
from collections import deque

import requests
import websocket


# =========================================================
# TESLA BOOM 1000 — REAL-TIME SPIKE DETECTOR + PRE-SPIKE AI
# =========================================================

PROJECT = "TESLA BOOM 1000"
SYMBOL = "BOOM1000"

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

DB_FILE = "dataset.json"

SESSION_SECONDS = 3000
SAVE_INTERVAL = 30
RECONNECT_DELAY = 5

# Seuil minimal en points de prix
MIN_SPIKE_JUMP = 5.0

# Seuils de classification
STRONG_SPIKE = 10.0
MAJOR_SPIKE = 20.0

# Analyse des ticks précédant le spike
WINDOWS = [20, 50, 100, 200]

# Taille de l'historique utilisé pour calculer le seuil adaptatif
BASELINE_SIZE = 500
SPIKE_MULTIPLIER = 10

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")


# =========================================================
# DATABASE
# =========================================================

db = {
    "project": PROJECT,
    "symbol": SYMBOL,
    "created_at": None,
    "updated_at": None,
    "stats": {
        "total_ticks": 0,
        "total_spikes": 0,
        "sessions": 0,
        "connection_errors": 0
    },
    "ticks": [],
    "spikes": [],
    "intervals": []
}

recent_quotes = deque(maxlen=500)
recent_deltas = deque(maxlen=BASELINE_SIZE)

last_spike_epoch = None
last_save = time.time()


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def load_database():
    global db, last_spike_epoch

    if not os.path.exists(DB_FILE):
        db["created_at"] = now_iso()
        return

    try:
        with open(DB_FILE, "r", encoding="utf-8") as f:
            old = json.load(f)

        for key in db:
            if key in old:
                db[key] = old[key]

        if not db.get("created_at"):
            db["created_at"] = now_iso()

        # Reconstruire les buffers à partir des anciens ticks
        ticks = db.get("ticks", [])

        for tick in ticks[-501:]:
            quote = float(tick["quote"])
            recent_quotes.append(quote)

        for i in range(1, min(len(ticks), BASELINE_SIZE + 1)):
            delta = float(ticks[-i]["quote"]) - float(ticks[-i - 1]["quote"])

            # Ne pas intégrer les grands mouvements haussiers
            # dans le calcul de la volatilité normale.
            if 0 < delta < MIN_SPIKE_JUMP:
                recent_deltas.append(abs(delta))
            elif delta <= 0:
                recent_deltas.append(abs(delta))

        spikes = db.get("spikes", [])

        if spikes:
            last_spike_epoch = spikes[-1].get("epoch")

        print("DATABASE LOADED")
        print("Ticks:", len(ticks))
        print("Spikes:", len(spikes))

    except Exception as e:
        print("DATABASE ERROR:", e)


def save_database():
    db["updated_at"] = now_iso()

    db["stats"]["total_ticks"] = len(db["ticks"])
    db["stats"]["total_spikes"] = len(db["spikes"])

    temp_file = DB_FILE + ".tmp"

    with open(temp_file, "w", encoding="utf-8") as f:
        json.dump(db, f, indent=2, ensure_ascii=False)

    os.replace(temp_file, DB_FILE)

    print("DATABASE SAVED")


# =========================================================
# TELEGRAM
# =========================================================

def telegram(message):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("TELEGRAM NOT CONFIGURED")
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"

    try:
        response = requests.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message,
                "disable_web_page_preview": True
            },
            timeout=15
        )

        response.raise_for_status()
        return True

    except Exception as e:
        print("TELEGRAM ERROR:", e)
        return False


# =========================================================
# SPIKE THRESHOLD
# =========================================================

def get_spike_threshold():

    if len(recent_deltas) < 30:
        return MIN_SPIKE_JUMP

    median_delta = statistics.median(recent_deltas)

    adaptive_threshold = median_delta * SPIKE_MULTIPLIER

    return max(MIN_SPIKE_JUMP, adaptive_threshold)


# =========================================================
# PRE-SPIKE ANALYSIS
# =========================================================

def analyze_window(quotes):

    if len(quotes) < 2:
        return None

    deltas = [
        quotes[i] - quotes[i - 1]
        for i in range(1, len(quotes))
    ]

    positive = sum(1 for x in deltas if x > 0)
    negative = sum(1 for x in deltas if x < 0)
    neutral = sum(1 for x in deltas if x == 0)

    absolute_moves = [abs(x) for x in deltas]

    return {
        "ticks": len(quotes),
        "net_movement": round(quotes[-1] - quotes[0], 5),
        "positive_moves": positive,
        "negative_moves": negative,
        "neutral_moves": neutral,
        "average_absolute_move": round(
            statistics.mean(absolute_moves), 6
        ) if absolute_moves else 0,
        "max_positive_move": round(max(deltas), 5),
        "max_negative_move": round(min(deltas), 5),
        "positive_ratio": round(
            positive / len(deltas), 4
        ) if deltas else 0,
        "negative_ratio": round(
            negative / len(deltas), 4
        ) if deltas else 0
    }


def analyze_pre_spike():

    result = {}

    history = list(recent_quotes)

    for window in WINDOWS:

        if len(history) >= window:
            selected = history[-window:]

            result[str(window)] = analyze_window(selected)

        else:
            result[str(window)] = None

    return result


# =========================================================
# SPIKE CLASSIFICATION
# =========================================================

def classify_spike(amplitude):

    if amplitude >= MAJOR_SPIKE:
        return "SPIKE MAJEUR"

    if amplitude >= STRONG_SPIKE:
        return "SPIKE FORT"

    return "SPIKE"


# =========================================================
# SPIKE DETECTION
# =========================================================

def detect_spike(previous_quote, current_quote, epoch):

    global last_spike_epoch

    amplitude = current_quote - previous_quote

    # Boom : on recherche les mouvements haussiers
    if amplitude <= 0:
        return

    threshold = get_spike_threshold()

    if amplitude < threshold:
        return

    # Éviter les doublons
    if last_spike_epoch == epoch:
        return

    level = classify_spike(amplitude)

    timestamp = datetime.fromtimestamp(
        epoch, timezone.utc
    ).isoformat()

    # Analyse avant d'ajouter le tick du spike
    pre_analysis = analyze_pre_spike()

    interval = None

    if last_spike_epoch is not None:
        interval = epoch - last_spike_epoch

        db["intervals"].append({
            "previous_spike_epoch": last_spike_epoch,
            "current_spike_epoch": epoch,
            "seconds": interval
        })

    spike = {
        "epoch": epoch,
        "timestamp": timestamp,
        "previous_quote": previous_quote,
        "current_quote": current_quote,
        "amplitude": round(amplitude, 5),
        "threshold": round(threshold, 5),
        "classification": level,
        "interval_since_previous": interval,
        "pre_spike_analysis": pre_analysis
    }

    db["spikes"].append(spike)

    last_spike_epoch = epoch

    print("\n================================")
    print("SPIKE DETECTED:", level)
    print("AMPLITUDE:", amplitude)
    print("PRICE:", current_quote)
    print("TIME:", timestamp)
    print("================================\n")

    # Enregistrement immédiat
    save_database()

    # Notification Telegram
    message = (
        "━━━━━━━━━━━━━━━━━━━━\n"
        "🚨 TESLA BOOM 1000\n"
        "━━━━━━━━━━━━━━━━━━━━\n\n"
        f"⚡ ÉVÉNEMENT : {level}\n"
        f"📊 Symbole : {SYMBOL}\n"
        f"📈 Amplitude : +{amplitude:.5f}\n"
        f"💰 Prix précédent : {previous_quote:.5f}\n"
        f"💰 Prix actuel : {current_quote:.5f}\n"
        f"🎯 Seuil détecté : {threshold:.5f}\n"
        f"🕒 Heure UTC : {timestamp}\n\n"
        "🔬 ANALYSE PRÉ-SPIKE\n"
        f"20 ticks : {pre_analysis['20']}\n"
        f"50 ticks : {pre_analysis['50']}\n"
        f"100 ticks : {pre_analysis['100']}\n"
        f"200 ticks : {pre_analysis['200']}\n\n"
        "━━━━━━━━━━━━━━━━━━━━"
    )

    telegram(message)


# =========================================================
# TICK PROCESSING
# =========================================================

def process_tick(quote, epoch):

    global last_save

    quote = float(quote)
    epoch = int(epoch)

    previous_quote = (
        recent_quotes[-1] if recent_quotes else None
    )

    if previous_quote is not None:

        delta = quote - previous_quote

        # Détecter AVANT de mettre à jour le baseline
        detect_spike(previous_quote, quote, epoch)

        # Le baseline ne doit pas absorber les spikes
        if abs(delta) < MIN_SPIKE_JUMP:
            recent_deltas.append(abs(delta))

    recent_quotes.append(quote)

    db["ticks"].append({
        "epoch": epoch,
        "timestamp": datetime.fromtimestamp(
            epoch, timezone.utc
        ).isoformat(),
        "quote": quote
    })

    if time.time() - last_save >= SAVE_INTERVAL:
        save_database()
        last_save = time.time()


# =========================================================
# DERIV CONNECTION
# =========================================================

def connect_deriv():

    print("CONNECTING TO DERIV...")

    ws = websocket.create_connection(
        WS_URL,
        timeout=20,
        origin="https://deriv.com"
    )

    ws.send(json.dumps({
        "ticks": SYMBOL,
        "subscribe": 1
    }))

    print("DERIV CONNECTED")
    return ws


def run_session():

    global last_save

    start_time = time.time()

    while time.time() - start_time < SESSION_SECONDS:

        ws = None

        try:
            ws = connect_deriv()

            while time.time() - start_time < SESSION_SECONDS:

                try:
                    raw = ws.recv()

                    if not raw:
                        continue

                    data = json.loads(raw)

                    if "error" in data:
                        print("DERIV API ERROR:", data["error"])
                        break

                    if "tick" in data:

                        tick = data["tick"]

                        process_tick(
                            tick["quote"],
                            tick["epoch"]
                        )

                except websocket.WebSocketTimeoutException:
                    continue

        except Exception as e:

            print("CONNECTION ERROR:", e)

            db["stats"]["connection_errors"] += 1
            save_database()

            time.sleep(RECONNECT_DELAY)

        finally:

            if ws:
                try:
                    ws.close()
                except Exception:
                    pass

    save_database()


# =========================================================
# MAIN
# =========================================================

def main():

    print("====================================")
    print(PROJECT)
    print("REAL-TIME SPIKE DETECTION + ANALYSIS")
    print("====================================")

    load_database()

    db["stats"]["sessions"] += 1

    telegram(
        "🟢 TESLA BOOM 1000\n"
        "Nouvelle session démarrée.\n"
        "Détection + analyse pré-spike activées."
    )

    try:
        run_session()

    except KeyboardInterrupt:
        print("STOPPED BY USER")

    except Exception:
        traceback.print_exc()

    finally:

        save_database()

        telegram(
            "🔵 TESLA BOOM 1000\n"
            "Session terminée.\n"
            f"Ticks : {len(db['ticks'])}\n"
            f"Spikes : {len(db['spikes'])}"
        )

        print("SESSION FINISHED")


if __name__ == "__main__":
    main()