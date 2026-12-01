import os
import json
import time
import math
import random
import statistics
import traceback
from datetime import datetime, timezone
from collections import deque

import requests
import websocket


# ============================================================
# TESLA BOOM 1000 — ADVANCED SPIKE PREDICTION ENGINE
# ============================================================

PROJECT = "TESLA BOOM 1000 PREDICTION ENGINE"
SYMBOL = "BOOM1000"

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
DB_FILE = "dataset.json"

SESSION_SECONDS = 3000
SAVE_INTERVAL = 30
RECONNECT_DELAY = 5

# Définition opérationnelle d'un spike
MIN_SPIKE_JUMP = 5.0

# Horizon de prédiction : spike dans les 50 prochains ticks
PREDICTION_HORIZON = 50

# Un nouvel échantillon de prédiction tous les 10 ticks
SAMPLE_EVERY = 10

# Historique pour l'analyse
WINDOWS = [10, 20, 50, 100, 200, 500]
MAX_TICKS = 100000
MAX_SAMPLES = 20000

# Conditions minimales pour démarrer la prédiction
MIN_TRAINING_SAMPLES = 100
MIN_POSITIVE_SAMPLES = 10

# Nombre de voisins pour le modèle
K_NEIGHBORS = 25

# Seuil d'alerte : score statistique minimum
ALERT_SCORE = 65

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")


# ============================================================
# DATABASE
# ============================================================

db = {
    "project": PROJECT,
    "symbol": SYMBOL,
    "created_at": None,
    "updated_at": None,

    "configuration": {
        "spike_definition": MIN_SPIKE_JUMP,
        "prediction_horizon_ticks": PREDICTION_HORIZON,
        "sample_every_ticks": SAMPLE_EVERY,
        "windows": WINDOWS
    },

    "stats": {
        "total_ticks": 0,
        "total_spikes": 0,
        "total_predictions": 0,
        "total_alerts": 0,
        "connection_errors": 0,
        "sessions": 0
    },

    "ticks": [],
    "spikes": [],
    "predictions": [],
    "training_samples": [],
    "intervals": [],
    "discoveries": {}
}

quotes = deque(maxlen=600)
tick_epochs = deque(maxlen=600)

# Échantillons dont le résultat futur n'est pas encore connu
pending_samples = []

last_spike_epoch = None
tick_counter = 0
last_save = 0
last_alert_tick = -999999


# ============================================================
# UTILITIES
# ============================================================

def now_iso():
    return datetime.now(timezone.utc).isoformat()


def median(values):
    return statistics.median(values) if values else 0.0


def safe_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


# ============================================================
# TELEGRAM
# ============================================================

def telegram(message):

    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("Telegram non configuré.")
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
        print("Telegram error:", e)
        return False


# ============================================================
# DATABASE LOAD / SAVE
# ============================================================

def load_database():

    global db, last_spike_epoch, tick_counter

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

        # Restaurer les derniers ticks
        for tick in db.get("ticks", [])[-600:]:
            quotes.append(safe_float(tick["quote"]))
            tick_epochs.append(int(tick["epoch"]))

        tick_counter = len(db.get("ticks", []))

        spikes = db.get("spikes", [])

        if spikes:
            last_spike_epoch = spikes[-1].get("epoch")

        print("DATABASE RESTORED")
        print("Ticks:", tick_counter)
        print("Spikes:", len(spikes))
        print("Training:", len(db.get("training_samples", [])))

    except Exception as e:
        print("DATABASE LOAD ERROR:", e)


def save_database():

    db["updated_at"] = now_iso()

    db["stats"]["total_ticks"] = len(db["ticks"])
    db["stats"]["total_spikes"] = len(db["spikes"])
    db["stats"]["total_predictions"] = len(db["predictions"])

    temp = DB_FILE + ".tmp"

    with open(temp, "w", encoding="utf-8") as f:
        json.dump(db, f, indent=2, ensure_ascii=False)

    os.replace(temp, DB_FILE)

    print("DATABASE SAVED")


# ============================================================
# FEATURE ENGINE
# ============================================================

def calculate_features():

    data = list(quotes)
    epochs = list(tick_epochs)

    features = {}

    for window in WINDOWS:

        if len(data) < window + 1:
            continue

        selected = data[-(window + 1):]
        selected_epochs = epochs[-(window + 1):]

        deltas = [
            selected[i] - selected[i - 1]
            for i in range(1, len(selected))
        ]

        absolute = [abs(x) for x in deltas]

        positive = sum(1 for x in deltas if x > 0)
        negative = sum(1 for x in deltas if x < 0)
        neutral = sum(1 for x in deltas if x == 0)

        reversals = sum(
            1 for i in range(1, len(deltas))
            if deltas[i] * deltas[i - 1] < 0
        )

        durations = [
            selected_epochs[i] - selected_epochs[i - 1]
            for i in range(1, len(selected_epochs))
        ]

        mean_abs = statistics.mean(absolute) if absolute else 0

        features[f"net_{window}"] = selected[-1] - selected[0]

        features[f"volatility_{window}"] = mean_abs

        features[f"max_move_{window}"] = max(absolute) if absolute else 0

        features[f"positive_ratio_{window}"] = positive / window

        features[f"negative_ratio_{window}"] = negative / window

        features[f"neutral_ratio_{window}"] = neutral / window

        features[f"reversal_ratio_{window}"] = reversals / window

        features[f"range_{window}"] = max(selected) - min(selected)

        features[f"duration_{window}"] = (
            statistics.mean(durations) if durations else 0
        )

        # Rapport volatilité récente / volatilité générale
        half = max(2, window // 2)

        recent_vol = statistics.mean(absolute[-half:]) if absolute else 0

        features[f"volatility_change_{window}"] = (
            recent_vol / mean_abs if mean_abs > 0 else 1
        )

    return features


# ============================================================
# TRAINING DATA
# ============================================================

def finalize_pending(current_tick):

    global pending_samples

    remaining = []

    for sample in pending_samples:

        age = current_tick - sample["tick_number"]

        if age > PREDICTION_HORIZON:
            sample["label"] = 0
            sample["outcome"] = "NO_SPIKE"
            sample["completed"] = True

            db["training_samples"].append(sample)

        elif sample.get("positive"):

            sample["label"] = 1
            sample["outcome"] = "SPIKE"
            sample["completed"] = True

            db["training_samples"].append(sample)

        else:
            remaining.append(sample)

    pending_samples = remaining

    db["training_samples"] = db["training_samples"][-MAX_SAMPLES:]


def mark_pending_spike(current_tick):

    for sample in pending_samples:

        age = current_tick - sample["tick_number"]

        if 1 <= age <= PREDICTION_HORIZON:
            sample["positive"] = True


# ============================================================
# MACHINE LEARNING — K NEAREST NEIGHBORS
# ============================================================

def train_and_predict(current_features):

    samples = [
        s for s in db["training_samples"]
        if s.get("completed")
        and isinstance(s.get("features"), dict)
    ]

    positives = sum(s.get("label") == 1 for s in samples)

    negatives = sum(s.get("label") == 0 for s in samples)

    if (
        len(samples) < MIN_TRAINING_SAMPLES
        or positives < MIN_POSITIVE_SAMPLES
        or negatives < MIN_TRAINING_SAMPLES // 2
    ):

        return {
            "status": "COLLECTING_DATA",
            "score": None,
            "training_samples": len(samples),
            "positive_samples": positives,
            "negative_samples": negatives
        }

    keys = sorted(
        k for k in current_features
        if all(k in s["features"] for s in samples[-1000:])
    )

    if not keys:
        return {
            "status": "INSUFFICIENT_FEATURES",
            "score": None
        }

    # Normalisation robuste par médiane et écart interquartile
    medians = {}
    scales = {}

    for key in keys:

        values = [
            safe_float(s["features"][key])
            for s in samples[-1000:]
        ]

        med = median(values)

        q1 = statistics.quantiles(values, n=4)[0] if len(values) >= 4 else med
        q3 = statistics.quantiles(values, n=4)[2] if len(values) >= 4 else med

        scale = max(abs(q3 - q1), 0.000001)

        medians[key] = med
        scales[key] = scale

    def distance(a, b):

        total = 0

        for key in keys:

            av = (safe_float(a[key]) - medians[key]) / scales[key]
            bv = (safe_float(b[key]) - medians[key]) / scales[key]

            total += (av - bv) ** 2

        return math.sqrt(total / len(keys))

    neighbors = []

    for sample in samples[-1000:]:

        d = distance(current_features, sample["features"])

        neighbors.append((d, sample["label"]))

    neighbors.sort(key=lambda x: x[0])

    nearest = neighbors[:K_NEIGHBORS]

    # Pondération par distance
    positive_weight = 0
    total_weight = 0

    for d, label in nearest:

        weight = 1 / (d + 0.01)

        total_weight += weight

        if label == 1:
            positive_weight += weight

    score = (
        positive_weight / total_weight * 100
        if total_weight else 0
    )

    return {
        "status": "MODEL_ACTIVE",
        "score": round(score, 2),
        "neighbors": len(nearest),
        "training_samples": len(samples),
        "positive_samples": positives,
        "negative_samples": negatives,
        "base_rate": round(
            positives / len(samples) * 100, 2
        )
    }


# ============================================================
# PATTERN DISCOVERY
# ============================================================

def discover_patterns():

    samples = [
        s for s in db["training_samples"]
        if s.get("completed")
    ]

    positives = [s for s in samples if s.get("label") == 1]
    negatives = [s for s in samples if s.get("label") == 0]

    if len(positives) < MIN_POSITIVE_SAMPLES or len(negatives) < 20:
        return {
            "status": "NOT_ENOUGH_DATA",
            "positive": len(positives),
            "negative": len(negatives)
        }

    results = []

    feature_keys = sorted(
        set.intersection(*[
            set(s["features"].keys()) for s in samples[-500:]
        ])
    ) if samples else []

    for key in feature_keys:

        pos_values = [
            safe_float(s["features"][key])
            for s in positives[-500:]
            if key in s["features"]
        ]

        neg_values = [
            safe_float(s["features"][key])
            for s in negatives[-500:]
            if key in s["features"]
        ]

        if len(pos_values) < 5 or len(neg_values) < 5:
            continue

        pos_median = median(pos_values)
        neg_median = median(neg_values)

        pos_low = sum(x <= pos_median for x in pos_values) / len(pos_values)

        neg_low = sum(x <= pos_median for x in neg_values) / len(neg_values)

        pos_high = sum(x >= pos_median for x in pos_values) / len(pos_values)

        neg_high = sum(x >= pos_median for x in neg_values) / len(neg_values)

        # Mesure simple de différence entre les distributions
        separation = abs(pos_median - neg_median)

        results.append({
            "feature": key,
            "positive_median": round(pos_median, 6),
            "negative_median": round(neg_median, 6),
            "distribution_difference": round(separation, 6),
            "positive_below_median": round(pos_low, 3),
            "negative_below_median": round(neg_low, 3),
            "positive_above_median": round(pos_high, 3),
            "negative_above_median": round(neg_high, 3)
        })

    results.sort(
        key=lambda x: x["distribution_difference"],
        reverse=True
    )

    return {
        "status": "ANALYSIS_COMPLETE",
        "positive_samples": len(positives),
        "negative_samples": len(negatives),
        "top_features": results[:30]
    }


# ============================================================
# SPIKE DETECTION
# ============================================================

def detect_spike(previous, current, epoch):

    global last_spike_epoch

    amplitude = current - previous

    if amplitude < MIN_SPIKE_JUMP:
        return

    if last_spike_epoch == epoch:
        return

    mark_pending_spike(tick_counter)

    interval = None

    if last_spike_epoch is not None:

        interval = epoch - last_spike_epoch

        db["intervals"].append({
            "previous_epoch": last_spike_epoch,
            "current_epoch": epoch,
            "seconds": interval
        })

    spike = {
        "epoch": epoch,
        "timestamp": datetime.fromtimestamp(
            epoch, timezone.utc
        ).isoformat(),
        "previous_quote": previous,
        "current_quote": current,
        "amplitude": round(amplitude, 5),
        "interval_since_previous": interval
    }

    db["spikes"].append(spike)

    last_spike_epoch = epoch

    save_database()

    message = (
        "🚨 TESLA BOOM 1000 — SPIKE CONFIRMED\n\n"
        f"Amplitude : +{amplitude:.5f}\n"
        f"Prix : {current:.5f}\n"
        f"Heure UTC : {spike['timestamp']}\n"
        f"Spikes historiques : {len(db['spikes'])}"
    )

    telegram(message)

    print("SPIKE CONFIRMED:", amplitude)


# ============================================================
# PREDICTION ENGINE
# ============================================================

def create_prediction():

    global last_alert_tick

    features = calculate_features()

    if not features:
        return

    result = train_and_predict(features)

    prediction = {
        "timestamp": now_iso(),
        "tick_number": tick_counter,
        "quote": quotes[-1],
        "horizon_ticks": PREDICTION_HORIZON,
        "features": features,
        "model": result
    }

    db["predictions"].append(prediction)

    db["predictions"] = db["predictions"][-MAX_SAMPLES:]

    db["stats"]["total_predictions"] += 1

    # Enregistrer cet instant pour évaluer les 50 ticks suivants
    pending_samples.append({
        "tick_number": tick_counter,
        "timestamp": prediction["timestamp"],
        "quote": quotes[-1],
        "features": features,
        "positive": False,
        "completed": False
    })

    if result.get("score") is None:
        print("MODEL:", result["status"])
        return

    score = result["score"]

    print(
        "PREDICTION SCORE:",
        score,
        "| Base rate:",
        result["base_rate"]
    )

    # Le score doit être comparé au taux de base
    # et pas interprété comme une probabilité garantie.
    if score >= ALERT_SCORE and tick_counter - last_alert_tick >= 100:

        last_alert_tick = tick_counter

        db["stats"]["total_alerts"] += 1

        telegram(
            "🧠 TESLA — POTENTIAL SPIKE SIGNAL\n\n"
            f"BOOM1000 : {quotes[-1]:.5f}\n"
            f"Score KNN : {score:.2f}/100\n"
            f"Taux historique de base : {result['base_rate']}%\n"
            f"Échantillons : {result['training_samples']}\n"
            f"Spikes dans les 50 ticks suivants : à vérifier\n\n"
            "Signal expérimental, en cours de validation."
        )


# ============================================================
# TICK PROCESSING
# ============================================================

def process_tick(quote, epoch):

    global tick_counter, last_save

    quote = float(quote)
    epoch = int(epoch)

    previous = quotes[-1] if quotes else None

    tick_counter += 1

    # Évaluer les prédictions précédentes
    finalize_pending(tick_counter)

    if previous is not None:

        # Détection du spike observé
        detect_spike(previous, quote, epoch)

    quotes.append(quote)
    tick_epochs.append(epoch)

    db["ticks"].append({
        "epoch": epoch,
        "timestamp": datetime.fromtimestamp(
            epoch, timezone.utc
        ).isoformat(),
        "quote": quote
    })

    db["ticks"] = db["ticks"][-MAX_TICKS:]

    # Prédiction à intervalles réguliers
    if tick_counter % SAMPLE_EVERY == 0:
        create_prediction()

    # Analyse des découvertes
    if tick_counter % 500 == 0:

        db["discoveries"] = discover_patterns()

        save_database()

    # Sauvegarde périodique
    if time.time() - last_save >= SAVE_INTERVAL:

        save_database()
        last_save = time.time()


# ============================================================
# DERIV CONNECTION
# ============================================================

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


# ============================================================
# SESSION
# ============================================================

def run_session():

    start = time.time()

    while time.time() - start < SESSION_SECONDS:

        ws = None

        try:

            ws = connect_deriv()

            while time.time() - start < SESSION_SECONDS:

                raw = ws.recv()

                if not raw:
                    continue

                data = json.loads(raw)

                if "error" in data:
                    print("DERIV ERROR:", data["error"])
                    break

                if "tick" in data:

                    tick = data["tick"]

                    process_tick(
                        tick["quote"],
                        tick["epoch"]
                    )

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

    # Finaliser la session sans attribuer de faux labels
    save_database()


# ============================================================
# MAIN
# ============================================================

def main():

    print("==========================================")
    print(PROJECT)
    print("PREDICTION + PATTERN DISCOVERY")
    print("==========================================")

    load_database()

    db["stats"]["sessions"] += 1

    telegram(
        "🟢 TESLA PREDICTION ENGINE\n"
        "Nouvelle session démarrée.\n"
        "Recherche des configurations pré-spike activée."
    )

    try:
        run_session()

    except KeyboardInterrupt:
        print("STOPPED")

    except Exception:
        traceback.print_exc()

    finally:

        db["discoveries"] = discover_patterns()

        save_database()

        telegram(
            "🔵 TESLA SESSION FINISHED\n\n"
            f"Ticks : {len(db['ticks'])}\n"
            f"Spikes : {len(db['spikes'])}\n"
            f"Predictions : {len(db['predictions'])}\n"
            f"Training samples : {len(db['training_samples'])}"
        )


if __name__ == "__main__":
    main()