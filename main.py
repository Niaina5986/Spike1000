import os
import json
import time
import signal
import statistics
from datetime import datetime, timezone
from collections import deque

import websocket

# =====================================================
# BOOM 1000 - SPIKE RESEARCH ENGINE V1
# =====================================================

PROJECT = "BOOM 1000 SPIKE RESEARCH ENGINE"

SYMBOL = "BOOM1000"

WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public"

DATA_FILE = "dataset.json"

# Durée maximale d'une session : 50 minutes
SESSION_SECONDS = 3000

# Sauvegarde périodique
SAVE_INTERVAL = 30

# Détection statistique
WINDOW_SIZE = 200
MIN_SPIKE_JUMP = 5.0
SPIKE_MULTIPLIER = 10

# Historique conservé
MAX_TICKS = 250000
MAX_SPIKES = 10000

# =====================================================
# DATABASE
# =====================================================

db = {
    "project": PROJECT,
    "symbol": SYMBOL,
    "created_at": datetime.now(timezone.utc).isoformat(),
    "updated_at": None,
    "statistics": {
        "total_ticks": 0,
        "total_spikes": 0,
        "sessions": 0,
        "connection_errors": 0
    },
    "ticks": [],
    "spikes": [],
    "intervals": [],
    "analysis": {}
}


def load_database():

    global db

    if os.path.exists(DATA_FILE):

        try:

            with open(DATA_FILE, "r") as f:
                old = json.load(f)

            for key in db:
                if key in old:
                    db[key] = old[key]

            print("DATABASE CHARGEE")

        except Exception as e:
            print("DATABASE ERROR:", e)

    else:
        print("CREATION AUTOMATIQUE DE dataset.json")


def save_database():

    db["updated_at"] = datetime.now(
        timezone.utc
    ).isoformat()

    tmp = DATA_FILE + ".tmp"

    with open(tmp, "w") as f:

        json.dump(
            db,
            f,
            indent=2,
            ensure_ascii=False
        )

    os.replace(tmp, DATA_FILE)

    print(
        "DATABASE SAUVEE | TICKS:",
        db["statistics"]["total_ticks"],
        "| SPIKES:",
        db["statistics"]["total_spikes"]
    )


# =====================================================
# SIGNAL HANDLING
# =====================================================

running = True


def stop_program(signum, frame):

    global running

    print("ARRET DEMANDE")

    running = False


signal.signal(signal.SIGTERM, stop_program)
signal.signal(signal.SIGINT, stop_program)


# =====================================================
# STATISTICAL ENGINE
# =====================================================

recent_deltas = deque(maxlen=WINDOW_SIZE)

recent_quotes = deque(maxlen=WINDOW_SIZE + 1)


def get_spike_threshold():

    if len(recent_deltas) < 30:

        return MIN_SPIKE_JUMP

    median_delta = statistics.median(
        recent_deltas
    )

    return max(
        MIN_SPIKE_JUMP,
        median_delta * SPIKE_MULTIPLIER
    )


def analyze_pre_spike():

    result = {}

    for n in [20, 50, 100, 200]:

        values = list(recent_quotes)[-n:]

        if len(values) < n:
            continue

        changes = [
            values[i] - values[i - 1]
            for i in range(1, len(values))
        ]

        result[str(n)] = {

            "ticks": n,

            "net_change": round(
                values[-1] - values[0], 5
            ),

            "positive_moves": sum(
                x > 0 for x in changes
            ),

            "negative_moves": sum(
                x < 0 for x in changes
            ),

            "average_absolute_move": round(
                statistics.mean(
                    abs(x) for x in changes
                ),
                6
            ),

            "maximum_positive_move": round(
                max(changes),
                6
            ),

            "maximum_negative_move": round(
                min(changes),
                6
            )
        }

    return result


# =====================================================
# SPIKE DETECTION
# =====================================================

def detect_spike(tick):

    if len(recent_quotes) == 0:
        return None

    previous = recent_quotes[-1]

    change = tick["quote"] - previous

    threshold = get_spike_threshold()

    # Boom 1000 : recherche des mouvements brusques
    # positifs.

    if change >= threshold:

        spike = {

            "id": db["statistics"]["total_spikes"] + 1,

            "timestamp": tick["timestamp"],

            "epoch": tick["epoch"],

            "price_before": previous,

            "price_after": tick["quote"],

            "amplitude": round(change, 6),

            "threshold": round(threshold, 6),

            "pre_spike_analysis": analyze_pre_spike()
        }

        return spike

    return None


# =====================================================
# INTERVAL ANALYSIS
# =====================================================

last_spike_epoch = None


def register_spike(spike):

    global last_spike_epoch

    if last_spike_epoch is not None:

        interval = (
            spike["epoch"] - last_spike_epoch
        )

        db["intervals"].append({

            "from_spike": last_spike_epoch,

            "to_spike": spike["epoch"],

            "seconds_between_spikes": interval

        })

    last_spike_epoch = spike["epoch"]

    db["spikes"].append(spike)

    db["statistics"]["total_spikes"] += 1

    print("\n")
    print("================================")
    print("       SPIKE DETECTE")
    print("================================")

    print("AMPLITUDE:", spike["amplitude"])

    print("PRICE:", spike["price_after"])

    print("PRE-SPIKE PATTERNS:")

    print(
        json.dumps(
            spike["pre_spike_analysis"],
            indent=2
        )
    )

    print("================================\n")


# =====================================================
# TICK PROCESSING
# =====================================================

def process_tick(data):

    global recent_quotes
    global recent_deltas

    tick_data = data.get("tick")

    if not tick_data:
        return

    quote = float(tick_data["quote"])

    epoch = int(tick_data["epoch"])

    timestamp = datetime.fromtimestamp(
        epoch,
        timezone.utc
    ).isoformat()

    tick = {

        "epoch": epoch,

        "timestamp": timestamp,

        "quote": quote,

        "bid": float(
            tick_data.get("bid", quote)
        ),

        "ask": float(
            tick_data.get("ask", quote)
        ),

        "symbol": tick_data.get(
            "symbol", SYMBOL
        )
    }

    # Ignorer les doublons éventuels

    if db["ticks"]:

        last_epoch = db["ticks"][-1]["epoch"]

        if epoch == last_epoch:
            return

    # Calcul du mouvement

    if recent_quotes:

        delta = quote - recent_quotes[-1]

        recent_deltas.append(abs(delta))

        spike = detect_spike(tick)

        if spike:
            register_spike(spike)

    recent_quotes.append(quote)

    db["ticks"].append(tick)

    db["statistics"]["total_ticks"] += 1

    # Limitation de la taille du JSON

    if len(db["ticks"]) > MAX_TICKS:

        db["ticks"] = db["ticks"][-MAX_TICKS:]

    if len(db["spikes"]) > MAX_SPIKES:

        db["spikes"] = db["spikes"][-MAX_SPIKES:]

    if len(db["intervals"]) > MAX_SPIKES:

        db["intervals"] = db["intervals"][-MAX_SPIKES:]

    if db["statistics"]["total_ticks"] % 100 == 0:

        print(
            "TICKS:",
            db["statistics"]["total_ticks"],
            "| PRICE:",
            quote
        )


# =====================================================
# HISTORICAL ANALYSIS
# =====================================================

def update_statistics():

    spikes = db["spikes"]

    intervals = [
        x["seconds_between_spikes"]
        for x in db["intervals"]
    ]

    analysis = {

        "total_ticks": db["statistics"]["total_ticks"],

        "total_spikes": len(spikes),

        "average_spike_interval_seconds": None,

        "minimum_interval": None,

        "maximum_interval": None,

        "average_spike_amplitude": None

    }

    if intervals:

        analysis["average_spike_interval_seconds"] = round(
            statistics.mean(intervals), 2
        )

        analysis["minimum_interval"] = min(intervals)

        analysis["maximum_interval"] = max(intervals)

    if spikes:

        analysis["average_spike_amplitude"] = round(
            statistics.mean(
                x["amplitude"] for x in spikes
            ),
            5
        )

    db["analysis"] = analysis


# =====================================================
# DERIV CONNECTION
# =====================================================

def connect_deriv():

    print("\nCONNEXION DERIV...")

    ws = websocket.create_connection(
        WS_URL,
        timeout=35,
        enable_multithread=True
    )

    print("CONNEXION REUSSIE")

    # Abonnement Boom 1000

    ws.send(json.dumps({

        "ticks": SYMBOL,

        "subscribe": 1,

        "req_id": 2001

    }))

    print("ABONNEMENT BOOM1000 ACTIVE")

    return ws


# =====================================================
# MAIN COLLECTOR
# =====================================================

def main():

    load_database()

    start = time.time()

    last_save = time.time()

    db["statistics"]["sessions"] += 1

    print("\n")
    print("====================================")
    print(PROJECT)
    print("====================================")

    print("SYMBOL:", SYMBOL)

    print("DURATION:", SESSION_SECONDS)

    print("SESSION:", db["statistics"]["sessions"])

    print("====================================")

    ws = None

    while running:

        if time.time() - start >= SESSION_SECONDS:
            break

        try:

            if ws is None:

                ws = connect_deriv()

            message = ws.recv()

            data = json.loads(message)

            if "error" in data:

                print("DERIV ERROR:", data["error"])

                time.sleep(3)

                continue

            if data.get("msg_type") == "tick":

                process_tick(data)

            # Sauvegarde périodique

            if time.time() - last_save >= SAVE_INTERVAL:

                update_statistics()

                save_database()

                last_save = time.time()

        except Exception as e:

            print("CONNECTION ERROR:", repr(e))

            db["statistics"]["connection_errors"] += 1

            if ws:

                try:
                    ws.close()
                except Exception:
                    pass

                ws = None

            if running:

                print("RECONNEXION DANS 5 SECONDES")

                time.sleep(5)

    if ws:

        try:
            ws.close()
        except Exception:
            pass

    update_statistics()

    save_database()

    print("\nSESSION TERMINEE")

    print(
        json.dumps(
            db["analysis"],
            indent=2
        )
    )


if __name__ == "__main__":

    main()