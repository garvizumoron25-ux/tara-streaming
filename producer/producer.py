import csv
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "tara-events"
)

DATA_FILE = os.getenv(
    "DATA_FILE",
    "/app/data/tara_maestra.csv"
)

EVENT_INTERVAL_SECONDS = float(
    os.getenv(
        "EVENT_INTERVAL_SECONDS",
        "5"
    )
)

NORMAL_PROBABILITY = float(
    os.getenv(
        "NORMAL_PROBABILITY",
        "0.80"
    )
)

LOWER_ALERT_PROBABILITY = float(
    os.getenv(
        "LOWER_ALERT_PROBABILITY",
        "0.10"
    )
)

UPPER_ALERT_PROBABILITY = float(
    os.getenv(
        "UPPER_ALERT_PROBABILITY",
        "0.10"
    )
)

TOLERANCIA_TARA_KG = float(
    os.getenv(
        "TOLERANCIA_TARA_KG",
        "500"
    )
)


def log(message):
    timestamp = datetime.now().strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    print(
        f"[producer] [{timestamp}] {message}",
        flush=True
    )


def wait_for_kafka(max_attempts=60):
    log(
        f"Esperando conexión con Kafka en "
        f"{KAFKA_BOOTSTRAP_SERVERS}..."
    )

    last_error = None

    for attempt in range(1, max_attempts + 1):

        try:

            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda value: json.dumps(
                    value,
                    ensure_ascii=False
                ).encode("utf-8"),
                retries=10,
                request_timeout_ms=10000,
                api_version_auto_timeout_ms=10000
            )

            log("Kafka disponible.")

            return producer

        except Exception as error:

            last_error = error

            log(
                f"Kafka todavía no está disponible "
                f"(intento {attempt}/{max_attempts})."
            )

            time.sleep(2)

    raise RuntimeError(
        "No fue posible conectarse a Kafka después de "
        f"{max_attempts} intentos: {last_error}"
    )


def normalize_column_name(column):
    if column is None:
        return ""

    return (
        column
        .strip()
        .replace("\ufeff", "")
        .lower()
    )


def load_vehicles():
    path = Path(DATA_FILE)

    if not path.exists():

        raise FileNotFoundError(
            f"No existe {DATA_FILE}"
        )

    log(
        f"Cargando archivo maestro: {DATA_FILE}"
    )

    vehicles = []

    with path.open(
        "r",
        encoding="cp1252",
        newline=""
    ) as file:

        reader = csv.DictReader(
            file,
            delimiter=";"
        )

        if not reader.fieldnames:

            raise ValueError(
                "El CSV no contiene encabezados."
            )

        original_fields = reader.fieldnames

        normalized_fields = {
            normalize_column_name(field): field
            for field in original_fields
        }

        required_columns = [
            "cu_vehiculo",
            "vehiculo",
            "transportista",
            "tara_kg"
        ]

        missing_columns = []

        for required in required_columns:

            if required not in normalized_fields:

                missing_columns.append(
                    required
                )

        if missing_columns:

            raise ValueError(
                "El CSV debe contener las columnas: "
                "cu_vehiculo, vehiculo, transportista, tara_Kg. "
                f"Columnas encontradas: {original_fields}"
            )

        cu_column = normalized_fields[
            "cu_vehiculo"
        ]

        vehiculo_column = normalized_fields[
            "vehiculo"
        ]

        transportista_column = normalized_fields[
            "transportista"
        ]

        tara_column = normalized_fields[
            "tara_kg"
        ]

        for row_number, row in enumerate(
            reader,
            start=2
        ):

            try:

                cu_vehiculo = (
                    row.get(cu_column) or ""
                ).strip()

                vehiculo = (
                    row.get(vehiculo_column) or ""
                ).strip()

                transportista = (
                    row.get(transportista_column) or ""
                ).strip()

                tara_raw = (
                    row.get(tara_column) or ""
                ).strip()

                if not cu_vehiculo:
                    log(
                        f"Fila {row_number} ignorada: "
                        "cu_vehiculo vacío."
                    )
                    continue

                if not vehiculo:
                    log(
                        f"Fila {row_number} ignorada: "
                        "vehiculo vacío."
                    )
                    continue

                if not transportista:
                    log(
                        f"Fila {row_number} ignorada: "
                        "transportista vacío."
                    )
                    continue

                if not tara_raw:
                    log(
                        f"Fila {row_number} ignorada: "
                        "tara_Kg vacía."
                    )
                    continue

                tara_kg = float(
                    tara_raw.replace(",", ".")
                )

                vehicles.append(
                    {
                        "cu_vehiculo": cu_vehiculo,
                        "vehiculo": vehiculo,
                        "transportista": transportista,
                        "tara_kg": tara_kg
                    }
                )

            except ValueError as error:

                log(
                    f"Fila {row_number} ignorada por "
                    f"error numérico: {error}"
                )

    if not vehicles:

        raise ValueError(
            "El archivo CSV no contiene registros "
            "válidos de vehículos."
        )

    log(
        f"Vehículos cargados correctamente: "
        f"{len(vehicles)}"
    )

    return vehicles


def validate_probabilities():

    total = (
        NORMAL_PROBABILITY
        + LOWER_ALERT_PROBABILITY
        + UPPER_ALERT_PROBABILITY
    )

    if abs(total - 1.0) > 0.000001:

        raise ValueError(
            "Las probabilidades deben sumar 1. "
            f"Valor actual: {total}"
        )

    probabilities = [
        NORMAL_PROBABILITY,
        LOWER_ALERT_PROBABILITY,
        UPPER_ALERT_PROBABILITY
    ]

    if any(
        probability < 0
        for probability in probabilities
    ):

        raise ValueError(
            "Las probabilidades no pueden ser negativas."
        )


def generate_measurement(vehicle):

    tara_base = vehicle["tara_kg"]

    scenario = random.choices(
        [
            "NORMAL",
            "ALERTA_INFERIOR",
            "ALERTA_SUPERIOR"
        ],
        weights=[
            NORMAL_PROBABILITY,
            LOWER_ALERT_PROBABILITY,
            UPPER_ALERT_PROBABILITY
        ],
        k=1
    )[0]

    if scenario == "NORMAL":

        deviation = random.uniform(
            -TOLERANCIA_TARA_KG * 0.50,
            TOLERANCIA_TARA_KG * 0.50
        )

    elif scenario == "ALERTA_INFERIOR":

        deviation = random.uniform(
            -TOLERANCIA_TARA_KG * 1.50,
            -TOLERANCIA_TARA_KG * 1.01
        )

    else:

        deviation = random.uniform(
            TOLERANCIA_TARA_KG * 1.01,
            TOLERANCIA_TARA_KG * 1.50
        )

    tara_medida = tara_base + deviation

    diferencia_kg = tara_medida - tara_base

    if tara_medida < tara_base - TOLERANCIA_TARA_KG:

        estado = "ALERTA_INFERIOR"

    elif tara_medida > tara_base + TOLERANCIA_TARA_KG:

        estado = "ALERTA_SUPERIOR"

    else:

        estado = "NORMAL"

    return {
        "tara_medida_kg": round(
            tara_medida,
            2
        ),
        "diferencia_kg": round(
            diferencia_kg,
            2
        ),
        "estado": estado
    }


def build_event(vehicle):

    measurement = generate_measurement(
        vehicle
    )

    event_id = (
        f"{vehicle['cu_vehiculo']}-"
        f"{int(time.time() * 1000)}-"
        f"{random.randint(1000, 9999)}"
    )

    event = {
        "event_id": event_id,
        "event_time": datetime.now(
            timezone.utc
        ).isoformat(),

        "cu_vehiculo": vehicle[
            "cu_vehiculo"
        ],

        "vehiculo": vehicle[
            "vehiculo"
        ],

        "transportista": vehicle[
            "transportista"
        ],

        "tara_registrada_kg": vehicle[
            "tara_kg"
        ],

        "tara_detectada_kg": measurement[
            "tara_medida_kg"
        ],

        "diferencia_kg": measurement[
            "diferencia_kg"
        ],

        "tolerancia_kg": TOLERANCIA_TARA_KG,

        "estado": measurement[
            "estado"
        ],

        "fuente": "tara_maestra.csv"
    }

    return event


def send_event(producer, event):

    future = producer.send(
        KAFKA_TOPIC,
        value=event
    )

    metadata = future.get(
        timeout=15
    )

    log(
        "Evento enviado correctamente | "
        f"topic={metadata.topic} | "
        f"partition={metadata.partition} | "
        f"offset={metadata.offset} | "
        f"vehiculo={event['vehiculo']} | "
        f"tara={event['tara_detectada_kg']} kg | "
        f"estado={event['estado']}"
    )


def main():

    log(
        "Iniciando productor de eventos de Tara."
    )

    log(
        f"Archivo de datos: {DATA_FILE}"
    )

    log(
        f"Topic Kafka: {KAFKA_TOPIC}"
    )

    log(
        f"Intervalo: {EVENT_INTERVAL_SECONDS} segundos"
    )

    log(
        f"Tolerancia: {TOLERANCIA_TARA_KG} kg"
    )

    validate_probabilities()

    vehicles = load_vehicles()

    producer = wait_for_kafka()

    log(
        "Productor listo. "
        "Iniciando generación de eventos."
    )

    try:

        while True:

            vehicle = random.choice(
                vehicles
            )

            event = build_event(
                vehicle
            )

            try:

                send_event(
                    producer,
                    event
                )

            except Exception as error:

                log(
                    f"Error enviando evento: {error}"
                )

            time.sleep(
                EVENT_INTERVAL_SECONDS
            )

    except KeyboardInterrupt:

        log(
            "Productor detenido manualmente."
        )

    finally:

        try:

            producer.flush()
            producer.close()

        except Exception:
            pass

        log(
            "Productor finalizado."
        )


if __name__ == "__main__":
    main()
