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
# TESLA BOOM1000 V2.1 — CORRECTED RESEARCH ENGINE
# ============================================================

PROJECT = "TESLA BOOM1000 V2.1"
SYMBOL = "BOOM1000"

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"
DB_FILE = "dataset.json"

SESSION_SECONDS = 3000
SAVE_INTERVAL = 30

RECONNECT_DELAY = 5
MAX_RECONNECT_DELAY = 60

SPIKE_THRESHOLD = 5.0

PREDICTION_HORIZON = 50
SAMPLE_INTERVAL = 10

MONTE_CARLO_CONFIGS = 5000
DISCOVERY_INTERVAL = 500

MAX_TRAINING = 20000
MAX_TICKS = 100000
MAX_PREDICTIONS = 20000

K_NEIGHBORS = 25
MIN_TRAINING = 100
MIN_POSITIVES = 10

ALERT_THRESHOLD = 65

TIMEFRAMES = [5, 10, 20, 50, 100]

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

random.seed()


# ============================================================
# DATABASE
# ============================================================

DEFAULT_STATS = {
    "total_ticks": 0,
    "total_spikes": 0,
    "total_predictions": 0,
    "total_alerts": 0,
    "sessions": 0,
    "connection_errors": 0,
    "configurations_generated": 0,
    "configurations_tested": 0,
    "configurations_evaluated": 0
}

db = {
    "project": PROJECT,
    "symbol": SYMBOL,
    "created_at": None,
    "updated_at": None,

    "stats": DEFAULT_STATS.copy(),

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


def mean(values):
    return statistics.mean(values) if values else 0.0


def median(values):
    return statistics.median(values) if values else 0.0


def safe_float(value, default=None):

    try:
        result = float(value)

        if math.isfinite(result):
            return result

    except (TypeError, ValueError):
        pass

    return default


def normalize_database():

    global db

    db.setdefault("stats", {})

    if not isinstance(db["stats"], dict):
        db["stats"] = {}

    for key, value in DEFAULT_STATS.items():
        db["stats"].setdefault(key, value)

    list_keys = [
        "ticks",
        "spikes",
        "predictions",
        "training_samples",
        "pending_samples",
        "intervals",
        "best_configurations"
    ]

    for key in list_keys:

        if not isinstance(db.get(key), list):
            db[key] = []

    if not isinstance(db.get("discoveries"), dict):
        db["discoveries"] = {}

    db.setdefault("project", PROJECT)
    db.setdefault("symbol", SYMBOL)
    db.setdefault("created_at", now_iso())
    db.setdefault("updated_at", now_iso())


# ============================================================
# TELEGRAM
# ============================================================

def telegram(message):

    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:

        print(
            "TELEGRAM NOT CONFIGURED: "
            "check TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID"
        )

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

        result = response.json()

        if not result.get("ok"):
            print("TELEGRAM API ERROR:", result)
            return False

        return True

    except Exception as error:

        print("TELEGRAM ERROR:", error)

        return False


# ============================================================
# LOAD DATABASE
# ============================================================

def load_database():

    global db
    global pending_samples
    global tick_counter
    global last_spike_epoch

    if not os.path.exists(DB_FILE):

        db["created_at"] = now_iso()

        normalize_database()

        print("NEW DATABASE CREATED")

        return

    try:

        with open(DB_FILE, "r", encoding="utf-8") as file:
            old = json.load(file)

        if not isinstance(old, dict):
            raise ValueError("Invalid dataset structure")

        # Fusion des anciennes données.
        for key in db:

            if key in old and key != "stats":
                db[key] = old[key]

        # Fusion des statistiques.
        old_stats = old.get("stats", {})

        if not isinstance(old_stats, dict):
            old_stats = {}

        db["stats"] = DEFAULT_STATS.copy()
        db["stats"].update(old_stats)

        normalize_database()

        # Restaurer les ticks récents.
        for tick in db["ticks"][-1500:]:

            quote = safe_float(tick.get("quote"))
            epoch = tick.get("epoch")

            if quote is None or epoch is None:
                continue

            quotes.append(quote)
            epochs.append(int(epoch))

        # Restaurer les prédictions en attente.
        pending_samples = db.get("pending_samples", [])

        if not isinstance(pending_samples, list):
            pending_samples = []

        tick_counter = int(
            db["stats"].get(
                "total_ticks",
                len(db["ticks"])
            )
        )

        # Dernier spike.
        if db["spikes"]:
            last_spike_epoch = db["spikes"][-1].get("epoch")

        print("=" * 45)
        print("DATABASE RESTORED")
        print("Ticks:", len(db["ticks"]))
        print("Spikes:", len(db["spikes"]))
        print("Training:", len(db["training_samples"]))
        print("Pending:", len(pending_samples))
        print(
            "Configurations generated:",
            db["stats"]["configurations_generated"]
        )
        print("=" * 45)

    except Exception:

        print("DATABASE LOAD ERROR")

        traceback.print_exc()

        raise


# ============================================================
# SAVE DATABASE
# ============================================================

def save_database():

    normalize_database()

    db["updated_at"] = now_iso()

    db["stats"]["total_ticks"] = tick_counter
    db["stats"]["total_spikes"] = len(db["spikes"])
    db["stats"]["total_predictions"] = len(db["predictions"])

    db["pending_samples"] = pending_samples

    db["ticks"] = db["ticks"][-MAX_TICKS:]

    db["training_samples"] = (
        db["training_samples"][-MAX_TRAINING:]
    )

    db["predictions"] = (
        db["predictions"][-MAX_PREDICTIONS:]
    )

    temporary_file = DB_FILE + ".tmp"

    with open(temporary_file, "w", encoding="utf-8") as file:

        json.dump(
            db,
            file,
            indent=2,
            ensure_ascii=False,
            allow_nan=False
        )

    os.replace(temporary_file, DB_FILE)

    print(
        "DATASET SAVED | "
        f"TICKS: {tick_counter} | "
        f"SPIKES: {len(db['spikes'])} | "
        f"TRAINING: {len(db['training_samples'])}"
    )


# ============================================================
# INDICATORS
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

    selected = changes[-period:]

    gains = [max(x, 0) for x in selected]
    losses = [max(-x, 0) for x in selected]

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
        abs(x - average)
        for x in selected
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

    selected = changes[-period:]

    positive = sum(max(x, 0) for x in selected)
    negative = sum(max(-x, 0) for x in selected)

    total = positive + negative

    if total == 0:
        return 0.0

    return abs(positive - negative) / total * 100


# ============================================================
# FEATURE ENGINE
# ============================================================

def build_features():

    data = list(quotes)

    if len(data) < 150:
        return {}

    features = {}

    for timeframe in TIMEFRAMES:

        sampled = data[::timeframe]

        # Garantir que le dernier prix soit présent.
        if not sampled or sampled[-1] != data[-1]:
            sampled.append(data[-1])

        if len(sampled) < 30:
            continue

        prefix = f"T{timeframe}_"

        indicators = {
            "RSI_7": rsi(sampled, 7),
            "RSI_14": rsi(sampled, 14),
            "RSI_21": rsi(sampled, 21),

            "MACD": macd(sampled),

            "EMA_9": ema(sampled, 9),
            "EMA_21": ema(sampled, 21),
            "EMA_50": ema(sampled, 50),

            "SMA_20": sma(sampled, 20),
            "SMA_50": sma(sampled, 50),

            "ROC_5": roc(sampled, 5),
            "ROC_10": roc(sampled, 10),

            "STOCH": stochastic(sampled, 14),
            "CCI": cci(sampled, 20),
            "WILLIAMS_R": williams_r(sampled, 14),

            "ATR": atr_proxy(sampled, 14),
            "ADX_PROXY": adx_proxy(sampled, 14),

            "RANGE_20": (
                max(sampled[-20:]) -
                min(sampled[-20:])
            )
        }

        for name, value in indicators.items():

            if value is not None:
                features[prefix + name] = value

        bb = bollinger(sampled, 20)

        if bb:

            features[prefix + "BB_WIDTH"] = bb["width"]

            features[prefix + "BB_POSITION"] = bb["position"]

        changes = [
            sampled[i] - sampled[i - 1]
            for i in range(1, len(sampled))
        ]

        selected = changes[-20:]

        if selected:

            features[prefix + "POSITIVE_RATIO"] = (
                sum(x > 0 for x in selected)
                / len(selected)
            )

            features[prefix + "NEGATIVE_RATIO"] = (
                sum(x < 0 for x in selected)
                / len(selected)
            )

            features[prefix + "REVERSALS"] = sum(
                selected[i] * selected[i - 1] < 0
                for i in range(1, len(selected))
            )

        if indicators["EMA_9"] is not None:

            features[prefix + "EMA_DISTANCE"] = (
                sampled[-1] - indicators["EMA_9"]
            )

    # Tick statistics.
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

    return {
        key: float(value)
        for key, value in features.items()
        if value is not None
        and math.isfinite(float(value))
    }


# ============================================================
# LABEL MANAGEMENT
# ============================================================

def mark_spike_samples():

    for sample in pending_samples:

        age = tick_counter - sample["tick_number"]

        if 1 <= age <= PREDICTION_HORIZON:
            sample["positive"] = True


def finalize_samples():

    global pending_samples

    remaining = []

    for sample in pending_samples:

        age = tick_counter - sample["tick_number"]

        if age >= PREDICTION_HORIZON:

            label = 1 if sample.get("positive") else 0

            sample["label"] = label
            sample["completed"] = True

            sample["outcome"] = (
                "SPIKE" if label == 1 else "NO_SPIKE"
            )

            db["training_samples"].append(sample)

        else:
            remaining.append(sample)

    pending_samples = remaining

    db["training_samples"] = (
        db["training_samples"][-MAX_TRAINING:]
    )


# ============================================================
# KNN — CORRECTED COMMON FEATURES
# ============================================================

def knn_predict(current):

    samples = [
        sample
        for sample in db["training_samples"]
        if sample.get("completed")
        and sample.get("label") in (0, 1)
        and isinstance(sample.get("features"), dict)
    ]

    positives = sum(
        sample["label"] == 1
        for sample in samples
    )

    negatives = len(samples) - positives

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

    reference = samples[-500:]

    # Calcul de la couverture des indicateurs.
    coverage = {}

    for key in current:

        count = 0

        for sample in reference:

            value = safe_float(
                sample["features"].get(key)
            )

            if value is not None:
                count += 1

        coverage[key] = count / len(reference)

    # Garder les indicateurs présents dans au moins 80 %.
    keys = [
        key
        for key, ratio in coverage.items()
        if ratio >= 0.80
    ]

    if len(keys) < 5:

        return {
            "status": "INSUFFICIENT_COMMON_FEATURES",
            "score": None,
            "common_features": len(keys),
            "reference_samples": len(reference)
        }

    # Ne conserver que les observations compatibles.
    compatible = []

    for sample in reference:

        valid = True

        for key in keys:

            if safe_float(
                sample["features"].get(key)
            ) is None:

                valid = False
                break

        if valid:
            compatible.append(sample)

    if len(compatible) < MIN_TRAINING:

        return {
            "status": "INSUFFICIENT_COMPATIBLE_SAMPLES",
            "score": None,
            "common_features": len(keys),
            "compatible_samples": len(compatible)
        }

    # Normalisation robuste.
    medians = {}
    scales = {}

    for key in keys:

        values = [
            float(sample["features"][key])
            for sample in compatible
        ]

        med = median(values)

        deviations = [
            abs(value - med)
            for value in values
        ]

        scale = max(
            median(deviations),
            0.000001
        )

        medians[key] = med
        scales[key] = scale

    def distance(a, b):

        total = 0.0

        for key in keys:

            x = (
                a[key] - medians[key]
            ) / scales[key]

            y = (
                b[key] - medians[key]
            ) / scales[key]

            total += (x - y) ** 2

        return math.sqrt(total / len(keys))

    neighbors = []

    for sample in compatible:

        d = distance(
            current,
            sample["features"]
        )

        neighbors.append((
            d,
            sample["label"]
        ))

    neighbors.sort(key=lambda item: item[0])

    selected = neighbors[:K_NEIGHBORS]

    if not selected:

        return {
            "status": "NO_NEIGHBORS",
            "score": None
        }

    weights = [
        (1 / (d + 0.01), label)
        for d, label in selected
    ]

    total_weight = sum(
        weight for weight, _ in weights
    )

    if total_weight <= 0:

        return {
            "status": "NO_WEIGHT",
            "score": None
        }

    score = (
        sum(
            weight
            for weight, label in weights
            if label == 1
        )
        / total_weight
        * 100
    )

    base_rate = (
        positives / len(samples) * 100
    )

    return {
        "status": "ACTIVE",
        "score": round(score, 2),
        "base_rate": round(base_rate, 2),
        "samples": len(samples),
        "compatible_samples": len(compatible),
        "positives": positives,
        "negatives": negatives,
        "neighbors": len(selected),
        "features": len(keys)
    }


# ============================================================
# MONTE CARLO
# ============================================================

def generate_configurations(features):

    keys = list(features.keys())

    if len(keys) < 2:
        return []

    configurations = []

    for _ in range(MONTE_CARLO_CONFIGS):

        size = random.randint(
            1,
            min(6, len(keys))
        )

        selected = random.sample(keys, size)

        config = []

        for key in selected:

            config.append({
                "feature": key,
                "direction": random.choice([
                    "HIGH",
                    "LOW"
                ]),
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
        return 0.0

    ordered = sorted(values)

    if threshold_type == "Q25":

        index = int(
            (len(ordered) - 1) * 0.25
        )

    elif threshold_type == "Q75":

        index = int(
            (len(ordered) - 1) * 0.75
        )

    else:
        return median(ordered)

    return ordered[index]


# ============================================================
# CONFIGURATION EVALUATION
# ============================================================

def evaluate_configurations(configurations):

    samples = [
        sample
        for sample in db["training_samples"]
        if sample.get("completed")
        and sample.get("label") in (0, 1)
        and isinstance(sample.get("features"), dict)
    ]

    if len(samples) < MIN_TRAINING:
        return []

    split = max(
        1,
        int(len(samples) * 0.70)
    )

    reference = samples[:split]
    validation = samples[split:]

    if not validation:
        return []

    results = []
    evaluated = 0

    for config in configurations:

        matched = []

        for sample in reference:

            features = sample["features"]

            if all(
                condition["feature"] in features
                for condition in config
            ):
                matched.append(features)

        if len(matched) < 20:
            continue

        thresholds = {}

        for condition in config:

            key = condition["feature"]

            thresholds[key] = get_threshold(
                [
                    row[key]
                    for row in matched
                ],
                condition["threshold_type"]
            )

        tp = 0
        fp = 0
        fn = 0

        for sample in validation:

            features = sample["features"]

            if not all(
                condition["feature"] in features
                for condition in config
            ):
                continue

            passed = True

            for condition in config:

                key = condition["feature"]

                value = features[key]
                threshold = thresholds[key]

                if condition["direction"] == "HIGH":

                    if value < threshold:
                        passed = False
                        break

                else:

                    if value > threshold:
                        passed = False
                        break

            if passed:

                if sample["label"] == 1:
                    tp += 1
                else:
                    fp += 1

            elif sample["label"] == 1:
                fn += 1

        precision = (
            tp / (tp + fp)
            if tp + fp else 0
        )

        recall = (
            tp / (tp + fn)
            if tp + fn else 0
        )

        f1 = (
            2 * precision * recall / (precision + recall)
            if precision + recall else 0
        )

        evaluated += 1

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

    db["stats"]["configurations_evaluated"] += evaluated
    db["stats"]["configurations_tested"] += evaluated

    results.sort(
        key=lambda item: item["f1"],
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

    if len(db["training_samples"]) < MIN_TRAINING:

        print(
            "DISCOVERY WAITING FOR TRAINING:",
            len(db["training_samples"])
        )

        return

    features = build_features()

    if not features:
        return

    configurations = generate_configurations(features)

    db["stats"]["configurations_generated"] += len(configurations)

    results = evaluate_configurations(configurations)

    if results:

        combined = (
            db.get("best_configurations", [])
            + results
        )

        combined.sort(
            key=lambda item: item.get("f1", 0),
            reverse=True
        )

        db["best_configurations"] = combined[:100]

        db["discoveries"] = {
            "updated_at": now_iso(),
            "feature_count": len(features),
            "configurations_generated": len(configurations),
            "configurations_evaluated": (
                db["stats"]["configurations_evaluated"]
            ),
            "top_results": results[:20]
        }

    print(
        "CONFIGURATIONS GENERATED:",
        len(configurations)
    )

    print(
        "CONFIGURATIONS EVALUATED TOTAL:",
        db["stats"]["configurations_evaluated"]
    )

    print(
        "BEST RESULTS:",
        len(results)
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
            epoch,
            timezone.utc
        ).isoformat(),

        "previous_quote": previous,
        "current_quote": current,

        "amplitude": round(amplitude, 5),

        "interval": interval
    }

    db["spikes"].append(spike)

    last_spike_epoch = epoch

    telegram(
        "🚨 TESLA V2.1 — SPIKE CONFIRMED\n\n"
        f"Symbol: {SYMBOL}\n"
        f"Amplitude: +{amplitude:.5f}\n"
        f"Price: {current:.5f}\n"
        f"Time: {spike['timestamp']}\n"
        f"Total spikes: {len(db['spikes'])}"
    )

    save_database()


# ============================================================
# PREDICTION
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

        print(
            "MODEL STATUS:",
            result["status"],
            "| TRAINING:",
            result.get("samples", 0),
            "| COMMON FEATURES:",
            result.get("common_features", 0)
        )

        return

    score = result["score"]
    base = result["base_rate"]

    print(
        "PREDICTION:",
        score,
        "| BASE:",
        base,
        "| FEATURES:",
        result["features"],
        "| SAMPLES:",
        result["samples"]
    )

    if (
        score >= ALERT_THRESHOLD
        and score >= base + 10
        and tick_counter - last_alert_tick >= 100
    ):

        last_alert_tick = tick_counter

        db["stats"]["total_alerts"] += 1

        telegram(
            "🧠 TESLA V2.1 — POTENTIAL SPIKE\n\n"
            f"Symbol: {SYMBOL}\n"
            f"Price: {quotes[-1]:.5f}\n"
            f"KNN score: {score:.2f}/100\n"
            f"Historical base rate: {base:.2f}%\n"
            f"Training samples: {result['samples']}\n"
            f"Compatible samples: {result['compatible_samples']}\n"
            f"Features compared: {result['features']}\n"
            f"Horizon: {PREDICTION_HORIZON} ticks\n\n"
            "STATUS: EXPERIMENTAL SIGNAL"
        )


# ============================================================
# PROCESS TICK
# ============================================================

def process_tick(quote, epoch):

    global tick_counter
    global last_save
    global last_discovery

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
            epoch,
            timezone.utc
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
        timeout=30,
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

    reconnect_delay = RECONNECT_DELAY

    while time.time() - start < SESSION_SECONDS:

        ws = None

        try:

            ws = connect_deriv()

            reconnect_delay = RECONNECT_DELAY

            while time.time() - start < SESSION_SECONDS:

                raw = ws.recv()

                if not raw:
                    continue

                data = json.loads(raw)

                if "error" in data:

                    print(
                        "DERIV ERROR:",
                        data["error"]
                    )

                    raise RuntimeError(
                        str(data["error"])
                    )

                if "tick" in data:

                    tick = data["tick"]

                    process_tick(
                        tick["quote"],
                        tick["epoch"]
                    )

        except Exception as error:

            print(
                "CONNECTION ERROR:",
                error
            )

            db["stats"]["connection_errors"] += 1

            save_database()

            print(
                "RECONNECTING IN",
                reconnect_delay,
                "SECONDS"
            )

            time.sleep(reconnect_delay)

            reconnect_delay = min(
                reconnect_delay * 2,
                MAX_RECONNECT_DELAY
            )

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
    print("MULTI-INDICATORS + KNN + MONTE CARLO")
    print("=" * 55)

    load_database()

    normalize_database()

    db["stats"]["sessions"] += 1

    last_discovery = tick_counter

    if TELEGRAM_TOKEN and TELEGRAM_CHAT_ID:

        telegram(
            "🟢 TESLA V2.1 STARTED\n\n"
            "BOOM1000\n"
            "Historical dataset restored.\n"
            "Multi-indicator engine active.\n"
            "KNN engine active.\n"
            "Monte Carlo discovery active."
        )

    else:

        print(
            "WARNING: TELEGRAM SECRETS NOT FOUND"
        )

    try:

        run_session()

    except KeyboardInterrupt:

        print("STOPPED")

    except Exception:

        traceback.print_exc()

    finally:

        save_database()

        stats = db.get("stats", {})

        telegram(
            "🔵 TESLA V2.1 SESSION FINISHED\n\n"
            f"Ticks: {tick_counter}\n"
            f"Spikes: {len(db['spikes'])}\n"
            f"Predictions: {len(db['predictions'])}\n"
            f"Training: {len(db['training_samples'])}\n"
            f"Generated configurations: "
            f"{stats.get('configurations_generated', 0)}\n"
            f"Evaluated configurations: "
            f"{stats.get('configurations_evaluated', 0)}\n"
            f"Connection errors: "
            f"{stats.get('connection_errors', 0)}"
        )


if __name__ == "__main__":
    main()