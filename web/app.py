import json
import os
import threading
import time
from collections import Counter, deque
from pathlib import Path

from confluent_kafka import Consumer, KafkaException
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "tara-results"
)

BUFFER_SIZE = max(
    50,
    int(
        os.getenv(
            "EVENT_BUFFER",
            "500"
        )
    )
)

events = deque(
    maxlen=BUFFER_SIZE
)

stats = Counter()

lock = threading.RLock()

health = {
    "consumer": False,
    "last_error": None
}

app = FastAPI(
    title="Control de Tara en Balanza",
    version="1.0.0"
)

app.mount(
    "/static",
    StaticFiles(directory=STATIC_DIR),
    name="static"
)

def consume_results():
    config = {
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "tara-dashboard",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True
    }

    while True:
        consumer = Consumer(config)

        try:
            consumer.subscribe([TOPIC])

            health["consumer"] = True

            while True:
                message = consumer.poll(1.0)

                if message is None:
                    continue

                if message.error():
                    raise KafkaException(message.error())

                try:
                    event = json.loads(
                        message.value().decode("utf-8")
                    )
                except Exception:
                    continue

                event["_partition"] = message.partition()
                event["_offset"] = message.offset()

                with lock:
                    events.appendleft(event)

                    stats["total"] += 1

                    if event.get("resultado") == "NORMAL":
                        stats["normal"] += 1

                    elif event.get("resultado") == "ALERTA":
                        stats["alertas"] += 1

                        if event.get("motivo") == "Tara peso menor":
                            stats["tara_peso_menor"] += 1

                        elif event.get("motivo") == "Tara peso mayor":
                            stats["tara_peso_mayor"] += 1

        except Exception as exc:
            health["consumer"] = False
            health["last_error"] = str(exc)

            time.sleep(3)

        finally:
            try:
                consumer.close()
            except Exception:
                pass

@app.on_event("startup")
def startup():
    thread = threading.Thread(
        target=consume_results,
        daemon=True,
        name="tara-results-consumer"
    )

    thread.start()

@app.get("/")
def index():
    return FileResponse(
        STATIC_DIR / "index.html"
    )

@app.get("/api/config")
def config():
    return {
        "kafka": {
            "bootstrap": BOOTSTRAP,
            "topic": TOPIC
        },
        "tara": {
            "tolerancia_kg": 200
        }
    }

@app.get("/api/events")
def get_events(limit: int = 100):
    limit = min(
        max(1, limit),
        BUFFER_SIZE
    )

    with lock:
        return {
            "events": list(events)[:limit]
        }

@app.get("/api/results")
def get_results(limit: int = 100):
    limit = min(
        max(1, limit),
        BUFFER_SIZE
    )

    with lock:
        return {
            "results": list(events)[:limit]
        }

@app.get("/api/status")
def status():
    with lock:
        total = stats["total"]
        alertas = stats["alertas"]

        porcentaje = (
            (alertas / total) * 100
            if total > 0
            else 0
        )

        return {
            "health": dict(health),
            "total": total,
            "normal": stats["normal"],
            "alertas": alertas,
            "tara_peso_menor": stats["tara_peso_menor"],
            "tara_peso_mayor": stats["tara_peso_mayor"],
            "porcentaje_alertas": round(
                porcentaje,
                2
            )
        }

@app.get("/api/health")
def health_endpoint():
    return {
        "status": (
            "ok"
            if health["consumer"]
            else "degraded"
        ),
        "consumer": health["consumer"],
        "last_error": health["last_error"]
    }
