"""Actividad 2: Productor de telemetría bruta de sensores.

Envía cada segundo un JSON con sensor_id, temperatura (15.0 - 38.0 °C)
y timestamp ISO-8601 al topic `telemetria-bruta`.
"""

from datetime import datetime
import json
import os
import random
import time
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC = os.getenv("KAFKA_TOPIC_BRUTA", "telemetria-bruta")
SENSORES = ["S-01", "S-02", "S-03", "S-04"]


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    print(f"Productor de sensores iniciado -> topic '{TOPIC}' ({BOOTSTRAP_SERVERS})")
    print("Presiona Ctrl+C para detener.\n")

    try:
        while True:
            sensor_id = random.choice(SENSORES)
            mensaje = {
                "sensor_id": sensor_id,
                "temperatura": round(random.uniform(15.0, 38.0), 2),
                "timestamp": datetime.now().isoformat(timespec="seconds"),
            }
            producer.send(TOPIC, key=sensor_id, value=mensaje)
            producer.flush()
            print(f"[BRUTA] {mensaje}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nProductor de sensores detenido por el usuario.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
