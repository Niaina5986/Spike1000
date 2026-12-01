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
# TESLA V2 — BILLION INDICATORS & CONFIGURATION ENGINE
# ============================================================

PROJECT = "TESLA BOOM 1000 V2"
SYMBOL = "BOOM1000"

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
DB_FILE = "dataset.json"

SESSION_SECONDS = 3000
SAVE_INTERVAL = 30
RECONNECT_DELAY = 5

SPIKE_THRESHOLD = 5.0
PREDICTION_HORIZON = 50
SAMPLE_INTERVAL = 10

# Exploration
MONTE_CARLO_CONFIGS = 5000
DISCOVERY_INTERVAL = 500
MAX_CONFIGURATIONS = 50000
MAX_TRAINING = 20000

# Prédiction
K_NEIGHBORS = 25
MIN_TRAINING = 100
MIN_POSITIVES = 10
ALERT_THRESHOLD = 65

# Échelles temporelles
TIMEFRAMES = [5, 10, 20, 50, 100]

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

random.seed(42)


# ============================================================
# DATABASE
# ============================================================

db = {
    "project": PROJECT,
    "symbol": SYMBOL,
    "created_at": None,
    "updated_at": None,

    "stats": {
        "total_ticks": 0,
        "total_spikes": 0,
        "total_predictions": 0,
        "total_alerts": 0,
        "sessions": 0,
        "connection_errors": 0,
        "configurations_generated": 0,
        "configurations_tested": 0
    },

    "ticks": [],
    "spikes": [],
    "predictions": [],
    "training_samples": [],
    "pending_samples": [],
    "intervals": [],

    "discoveries": {},
    "best_configurations": []
}

quotes = deque(maxlen=1500)
epochs = deque(maxlen=1500)

pending_samples = []

tick_counter = 0
last_spike_epoch = None
last_save = 0
last_discovery = 0
last_alert_tick = -999999


# ============================================================
# UTILITIES
# ============================================================

def now_iso():
    return datetime.now(timezone.utc).isoformat()


def median(values):
    return statistics.median(values) if values else 0.0


def mean(values):
    return statistics.mean(values) if values else 0.0


def clamp(value, low, high):
    return max(low, min(high, value))


# ============================================================
# TELEGRAM
# ============================================================

def telegram(message):

    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("Telegram non configuré.")
        return False

    try:
        response = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": message
            },
            timeout=15
        )

        response.raise_for_status()
        return True

    except Exception as e:
        print("TELEGRAM ERROR:", e)
        return False


# ============================================================
# LOAD DATABASE
# ============================================================

def load_database():

    global db, pending_samples
    global tick_counter, last_spike_epoch

    if not os.path.exists(DB_FILE):
        db["created_at"] = now_iso()
        return

    try:

        with open(DB_FILE, "r", encoding="utf-8") as f:
            old = json.load(f)

        # Conserver toutes les données V1 compatibles
        for key in db:
            if key in old:
                db[key] = old[key]

        if not db.get("created_at"):
            db["created_at"] = now_iso()

        # Restaurer les anciens ticks
        for tick in db.get("ticks", [])[-1500:]:

            quotes.append(float(tick["quote"]))
            epochs.append(int(tick["epoch"]))

        # Restaurer les prédictions en attente
        pending_samples = db.get("pending_samples", [])

        tick_counter = db.get("stats", {}).get(
            "total_ticks", len(db["ticks"])
        )

        spikes = db.get("spikes", [])

        if spikes:
            last_spike_epoch = spikes[-1].get("epoch")

        print("V1/V2 DATABASE RESTORED")
        print("Ticks:", len(db["ticks"]))
        print("Spikes:", len(spikes))
        print("Training:", len(db["training_samples"]))
        print("Pending:", len(pending_samples))

    except Exception as e:
        print("DATABASE ERROR:", e)


# ============================================================
# SAVE DATABASE
# ============================================================

def save_database():

    db["updated_at"] = now_iso()

    db["stats"]["total_ticks"] = tick_counter
    db["stats"]["total_spikes"] = len(db["spikes"])
    db["stats"]["total_predictions"] = len(db["predictions"])

    db["pending_samples"] = pending_samples

    db["ticks"] = db["ticks"][-100000:]
    db["predictions"] = db["predictions"][-MAX_TRAINING:]
    db["training_samples"] = db["training_samples"][-MAX_TRAINING:]

    temp = DB_FILE + ".tmp"

    with open(temp, "w", encoding="utf-8") as f:
        json.dump(db, f, indent=2, ensure_ascii=False)

    os.replace(temp, DB_FILE)

    print("DATASET SAVED")


# ============================================================
# BASIC INDICATORS
# ============================================================

def ema(values, period):

    if len(values) < period:
        return None

    alpha = 2 / (period + 1)

    result = mean(values[:period])

    for value in values[period:]:
        result = alpha * value + (1 - alpha) * result

    return result


def sma(values, period):

    if len(values) < period:
        return None

    return mean(values[-period:])


def rsi(values, period=14):

    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    gains = [max(x, 0) for x in changes[-period:]]
    losses = [max(-x, 0) for x in changes[-period:]]

    avg_gain = mean(gains)
    avg_loss = mean(losses)

    if avg_loss == 0:
        return 100.0

    rs = avg_gain / avg_loss

    return 100 - (100 / (1 + rs))


def macd(values):

    fast = ema(values, 12)
    slow = ema(values, 26)

    if fast is None or slow is None:
        return None

    return fast - slow


def bollinger(values, period=20):

    if len(values) < period:
        return None

    selected = values[-period:]

    middle = mean(selected)
    deviation = statistics.pstdev(selected)

    upper = middle + 2 * deviation
    lower = middle - 2 * deviation

    width = upper - lower

    position = (
        (values[-1] - lower) / width
        if width else 0.5
    )

    return {
        "upper": upper,
        "middle": middle,
        "lower": lower,
        "width": width,
        "position": position
    }


def roc(values, period=10):

    if len(values) < period + 1:
        return None

    old = values[-period - 1]

    if old == 0:
        return None

    return (values[-1] - old) / abs(old) * 100


def stochastic(values, period=14):

    if len(values) < period:
        return None

    selected = values[-period:]

    low = min(selected)
    high = max(selected)

    if high == low:
        return 50.0

    return (values[-1] - low) / (high - low) * 100


def cci(values, period=20):

    if len(values) < period:
        return None

    selected = values[-period:]

    average = mean(selected)

    deviation = mean([
        abs(x - average) for x in selected
    ])

    if deviation == 0:
        return 0.0

    return (values[-1] - average) / (0.015 * deviation)


def williams_r(values, period=14):

    if len(values) < period:
        return None

    selected = values[-period:]

    high = max(selected)
    low = min(selected)

    if high == low:
        return -50.0

    return -100 * (high - values[-1]) / (high - low)


def atr_proxy(values, period=14):

    if len(values) < period + 1:
        return None

    changes = [
        abs(values[i] - values[i - 1])
        for i in range(1, len(values))
    ]

    return mean(changes[-period:])


def adx_proxy(values, period=14):

    if len(values) < period + 1:
        return None

    changes = [
        values[i] - values[i - 1]
        for i in range(1, len(values))
    ]

    positive = sum(max(x, 0) for x in changes[-period:])
    negative = sum(max(-x, 0) for x in changes[-period:])

    total = positive + negative

    if total == 0:
        return 0.0

    return abs(positive - negative) / total * 100


# ============================================================
# MULTI-TIMEFRAME FEATURES
# ============================================================

def build_features():

    data = list(quotes)

    if len(data) < 150:
        return {}

    features = {}

    # Indicateurs calculés sur plusieurs échelles
    for timeframe in TIMEFRAMES:

        sampled = data[::timeframe]

        # Ajouter le prix actuel
        if not sampled or sampled[-1] != data[-1]:
            sampled.append(data[-1])

        if len(sampled) < 30:
            continue

        prefix = f"T{timeframe}_"

        features[prefix + "RSI_7"] = rsi(sampled, 7)
        features[prefix + "RSI_14"] = rsi(sampled, 14)
        features[prefix + "RSI_21"] = rsi(sampled, 21)

        features[prefix + "MACD"] = macd(sampled)

        features[prefix + "EMA_9"] = ema(sampled, 9)
        features[prefix + "EMA_21"] = ema(sampled, 21)
        features[prefix + "EMA_50"] = ema(sampled, 50)

        features[prefix + "SMA_20"] = sma(sampled, 20)
        features[prefix + "SMA_50"] = sma(sampled, 50)

        bb = bollinger(sampled, 20)

        if bb:
            features[prefix + "BB_WIDTH"] = bb["width"]
            features[prefix + "BB_POSITION"] = bb["position"]

        features[prefix + "ROC_5"] = roc(sampled, 5)
        features[prefix + "ROC_10"] = roc(sampled, 10)

        features[prefix + "STOCH"] = stochastic(sampled, 14)

        features[prefix + "CCI"] = cci(sampled, 20)

        features[prefix + "WILLIAMS_R"] = williams_r(sampled, 14)

        features[prefix + "ATR"] = atr_proxy(sampled, 14)

        features[prefix + "ADX_PROXY"] = adx_proxy(sampled, 14)

        features[prefix + "RANGE_20"] = (
            max(sampled[-20:]) - min(sampled[-20:])
        )

        changes = [
            sampled[i] - sampled[i - 1]
            for i in range(1, len(sampled))
        ]

        features[prefix + "POSITIVE_RATIO"] = (
            sum(x > 0 for x in changes[-20:]) / 20
        )

        features[prefix + "NEGATIVE_RATIO"] = (
            sum(x < 0 for x in changes[-20:]) / 20
        )

        features[prefix + "REVERSALS"] = sum(
            changes[i] * changes[i - 1] < 0
            for i in range(1, len(changes[-20:]))
        )

        # Distance entre les moyennes
        if features[prefix + "EMA_9"] is not None:
            features[prefix + "EMA_DISTANCE"] = (
                sampled[-1] - features[prefix + "EMA_9"]
            )

    # Indicateurs personnalisés sur les ticks
    deltas = [
        data[i] - data[i - 1]
        for i in range(1, len(data))
    ]

    for window in [10, 20, 50, 100, 200]:

        selected = deltas[-window:]

        if len(selected) < window:
            continue

        absolute = [abs(x) for x in selected]

        features[f"TICK_VOL_{window}"] = mean(absolute)

        features[f"TICK_MEDIAN_{window}"] = median(absolute)

        features[f"TICK_MAX_{window}"] = max(absolute)

        features[f"TICK_NET_{window}"] = sum(selected)

        features[f"TICK_STD_{window}"] = (
            statistics.pstdev(selected)
        )

        features[f"TICK_POSITIVE_{window}"] = (
            sum(x > 0 for x in selected) / window
        )

        features[f"TICK_NEGATIVE_{window}"] = (
            sum(x < 0 for x in selected) / window
        )

    # Supprimer les valeurs non calculables
    return {
        key: float(value)
        for key, value in features.items()
        if value is not None and math.isfinite(float(value))
    }


# ============================================================
# PENDING LABELS
# ============================================================

def finalize_samples():

    global pending_samples

    remaining = []

    for sample in pending_samples:

        age = tick_counter - sample["tick_number"]

        if age >= PREDICTION_HORIZON:

            sample["label"] = 1 if sample["positive"] else 0
            sample["completed"] = True

            sample["outcome"] = (
                "SPIKE" if sample["positive"] else "NO_SPIKE"
            )

            db["training_samples"].append(sample)

        else:
            remaining.append(sample)

    pending_samples = remaining


def mark_spike_samples():

    for sample in pending_samples:

        age = tick_counter - sample["tick_number"]

        if 1 <= age <= PREDICTION_HORIZON:
            sample["positive"] = True


# ============================================================
# DISTANCE MODEL
# ============================================================

def knn_predict(current):

    samples = [
        s for s in db["training_samples"]
        if s.get("completed")
        and isinstance(s.get("features"), dict)
    ]

    positives = sum(s.get("label") == 1 for s in samples)

    negatives = sum(s.get("label") == 0 for s in samples)

    if (
        len(samples) < MIN_TRAINING
        or positives < MIN_POSITIVES
        or negatives < MIN_TRAINING // 2
    ):

        return {
            "status": "LEARNING",
            "score": None,
            "samples": len(samples),
            "positives": positives,
            "negatives": negatives
        }

    # Caractéristiques communes
    keys = [
        key for key in current
        if all(key in s["features"] for s in samples[-500:])
    ]

    if not keys:
        return {
            "status": "NO_COMMON_FEATURES",
            "score": None
        }

    reference = samples[-500:]

    medians = {}
    scales = {}

    for key in keys:

        values = [
            s["features"][key] for s in reference
        ]

        med = median(values)

        deviations = [
            abs(x - med) for x in values
        ]

        scale = max(median(deviations), 0.000001)

        medians[key] = med
        scales[key] = scale

    def distance(a, b):

        total = 0

        for key in keys:

            x = (a[key] - medians[key]) / scales[key]
            y = (b[key] - medians[key]) / scales[key]

            total += (x - y) ** 2

        return math.sqrt(total / len(keys))

    neighbors = []

    for sample in reference:

        d = distance(current, sample["features"])

        neighbors.append((
            d,
            sample["label"]
        ))

    neighbors.sort(key=lambda x: x[0])

    selected = neighbors[:K_NEIGHBORS]

    weights = []

    for d, label in selected:

        weight = 1 / (d + 0.01)

        weights.append((weight, label))

    total_weight = sum(w for w, _ in weights)

    score = (
        sum(w for w, label in weights if label == 1)
        / total_weight * 100
    )

    base_rate = positives / len(samples) * 100

    return {
        "status": "ACTIVE",
        "score": round(score, 2),
        "base_rate": round(base_rate, 2),
        "samples": len(samples),
        "positives": positives,
        "negatives": negatives,
        "neighbors": len(selected),
        "features": len(keys)
    }


# ============================================================
# MONTE CARLO CONFIGURATION ENGINE
# ============================================================

def generate_configurations(features):

    keys = list(features.keys())

    if len(keys) < 2:
        return []

    configurations = []

    for _ in range(MONTE_CARLO_CONFIGS):

        size = random.randint(1, min(6, len(keys)))

        selected = random.sample(keys, size)

        config = []

        for key in selected:

            config.append({
                "feature": key,
                "direction": random.choice(["HIGH", "LOW"]),
                "threshold_type": random.choice([
                    "MEDIAN",
                    "Q25",
                    "Q75"
                ])
            })

        configurations.append(config)

    return configurations


def get_threshold(values, threshold_type):

    if not values:
        return 0

    ordered = sorted(values)

    if threshold_type == "Q25":
        return ordered[int(len(ordered) * 0.25)]

    if threshold_type == "Q75":
        return ordered[int(len(ordered) * 0.75)]

    return median(ordered)


# ============================================================
# CONFIGURATION EVALUATION
# ============================================================

def evaluate_configurations(configurations):

    samples = [
        s for s in db["training_samples"]
        if s.get("completed")
    ]

    if len(samples) < MIN_TRAINING:
        return []

    # Évaluation sur la partie chronologiquement la plus récente.
    # Les premières observations servent à établir les seuils.
    split = max(1, int(len(samples) * 0.7))

    reference = samples[:split]
    validation = samples[split:]

    if not validation:
        return []

    results = []

    for config in configurations:

        matched = []

        for sample in reference:

            features = sample["features"]

            if all(c["feature"] in features for c in config):
                matched.append(features)

        if len(matched) < 20:
            continue

        thresholds = {}

        for condition in config:

            key = condition["feature"]

            thresholds[key] = get_threshold(
                [x[key] for x in matched],
                condition["threshold_type"]
            )

        tp = 0
        fp = 0
        fn = 0

        for sample in validation:

            features = sample["features"]

            if not all(c["feature"] in features for c in config):
                continue

            passed = True

            for condition in config:

                key = condition["feature"]
                value = features[key]
                threshold = thresholds[key]

                if condition["direction"] == "HIGH":
                    passed = passed and value >= threshold
                else:
                    passed = passed and value <= threshold

            if passed:

                if sample["label"] == 1:
                    tp += 1
                else:
                    fp += 1

            elif sample["label"] == 1:
                fn += 1

        precision = tp / (tp + fp) if tp + fp else 0

        recall = tp / (tp + fn) if tp + fn else 0

        f1 = (
            2 * precision * recall / (precision + recall)
            if precision + recall else 0
        )

        results.append({
            "conditions": config,
            "thresholds": thresholds,
            "true_positive": tp,
            "false_positive": fp,
            "false_negative": fn,
            "precision": round(precision * 100, 2),
            "recall": round(recall * 100, 2),
            "f1": round(f1 * 100, 2),
            "validation_samples": len(validation)
        })

    results.sort(
        key=lambda x: x["f1"],
        reverse=True
    )

    return results[:100]


# ============================================================
# PATTERN DISCOVERY
# ============================================================

def discover_patterns():

    print("STARTING MONTE CARLO DISCOVERY")

    if len(quotes) < 200:
        return

    features = build_features()

    if not features:
        return

    configurations = generate_configurations(features)

    db["stats"]["configurations_generated"] += len(configurations)

    results = evaluate_configurations(configurations)

    db["stats"]["configurations_tested"] += len(configurations)

    if results:

        old = db.get("best_configurations", [])

        combined = old + results

        combined.sort(
            key=lambda x: x.get("f1", 0),
            reverse=True
        )

        db["best_configurations"] = combined[:100]

        db["discoveries"] = {
            "updated_at": now_iso(),
            "feature_count": len(features),
            "configurations_generated": len(configurations),
            "top_results": results[:20]
        }

    print(
        "CONFIGURATIONS GENERATED:",
        len(configurations)
    )


# ============================================================
# SPIKE DETECTION
# ============================================================

def detect_spike(previous, current, epoch):

    global last_spike_epoch

    amplitude = current - previous

    if amplitude < SPIKE_THRESHOLD:
        return

    if last_spike_epoch == epoch:
        return

    mark_spike_samples()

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
        "interval": interval
    }

    db["spikes"].append(spike)

    last_spike_epoch = epoch

    telegram(
        "🚨 TESLA V2 — SPIKE CONFIRMED\n\n"
        f"BOOM1000\n"
        f"Amplitude: +{amplitude:.5f}\n"
        f"Price: {current:.5f}\n"
        f"Time: {spike['timestamp']}\n"
        f"Total spikes: {len(db['spikes'])}"
    )

    save_database()


# ============================================================
# PREDICTION ENGINE
# ============================================================

def predict():

    global last_alert_tick

    features = build_features()

    if not features:
        return

    result = knn_predict(features)

    record = {
        "timestamp": now_iso(),
        "tick_number": tick_counter,
        "quote": quotes[-1],
        "horizon": PREDICTION_HORIZON,
        "features": features,
        "model": result
    }

    db["predictions"].append(record)

    pending_samples.append({
        "tick_number": tick_counter,
        "timestamp": record["timestamp"],
        "quote": quotes[-1],
        "features": features,
        "positive": False,
        "completed": False
    })

    if result.get("score") is None:
        print("MODEL STATUS:", result["status"])
        return

    score = result["score"]

    base = result["base_rate"]

    print(
        "PREDICTION:",
        score,
        "BASE:",
        base
    )

    # Le score doit dépasser à la fois le seuil d'alerte
    # et le taux de base d'une marge minimale.
    if (
        score >= ALERT_THRESHOLD
        and score >= base + 10
        and tick_counter - last_alert_tick >= 100
    ):

        last_alert_tick = tick_counter

        db["stats"]["total_alerts"] += 1

        telegram(
            "🧠 TESLA V2 — POTENTIAL SPIKE\n\n"
            f"BOOM1000: {quotes[-1]:.5f}\n"
            f"KNN similarity score: {score:.2f}/100\n"
            f"Historical base rate: {base:.2f}%\n"
            f"Training samples: {result['samples']}\n"
            f"Features compared: {result['features']}\n"
            f"Horizon: {PREDICTION_HORIZON} ticks\n\n"
            "STATUS: EXPERIMENTAL SIGNAL"
        )


# ============================================================
# PROCESS TICK
# ============================================================

def process_tick(quote, epoch):

    global tick_counter, last_save, last_discovery

    quote = float(quote)
    epoch = int(epoch)

    previous = quotes[-1] if quotes else None

    tick_counter += 1

    finalize_samples()

    if previous is not None:
        detect_spike(previous, quote, epoch)

    quotes.append(quote)
    epochs.append(epoch)

    db["ticks"].append({
        "epoch": epoch,
        "timestamp": datetime.fromtimestamp(
            epoch, timezone.utc
        ).isoformat(),
        "quote": quote
    })

    if tick_counter % SAMPLE_INTERVAL == 0:
        predict()

    if tick_counter - last_discovery >= DISCOVERY_INTERVAL:

        discover_patterns()

        last_discovery = tick_counter

        save_database()

    if time.time() - last_save >= SAVE_INTERVAL:

        save_database()

        last_save = time.time()


# ============================================================
# DERIV CONNECTION
# ============================================================

def connect_deriv():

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

    save_database()


# ============================================================
# MAIN
# ============================================================

def main():

    global last_discovery

    print("=" * 55)
    print(PROJECT)
    print("INDICATORS + MONTE CARLO + PATTERN DISCOVERY")
    print("=" * 55)

    load_database()

    db["stats"]["sessions"] += 1

    last_discovery = tick_counter

    telegram(
        "🟢 TESLA V2 STARTED\n\n"
        "BOOM1000\n"
        "Multi-indicator analysis activated.\n"
        "Monte Carlo configuration search activated."
    )

    try:
        run_session()

    except KeyboardInterrupt:
        print("STOPPED")

    except Exception:
        traceback.print_exc()

    finally:

        save_database()

        telegram(
            "🔵 TESLA V2 SESSION FINISHED\n\n"
            f"Ticks: {tick_counter}\n"
            f"Spikes: {len(db['spikes'])}\n"
            f"Predictions: {len(db['predictions'])}\n"
            f"Training: {len(db['training_samples'])}\n"
            f"Configurations generated: "
            f"{db['stats']['configurations_generated']}"
        )


if __name__ == "__main__":
    main()