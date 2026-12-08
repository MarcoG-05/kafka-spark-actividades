"""Actividad 1: Productor IoT de sensores de invernadero.

Publica lecturas de temperatura (15.0 - 38.0 °C) de los sensores S-01 a S-04
cada 2 segundos en el topic de Kafka `telemetria-iot`.
"""

import json
import os
import random
import time
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC = os.getenv("KAFKA_TOPIC_IOT", "telemetria-iot")
SENSORES = ["S-01", "S-02", "S-03", "S-04"]


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    print(f"Productor IoT iniciado -> topic '{TOPIC}' ({BOOTSTRAP_SERVERS})")
    print("Presiona Ctrl+C para detener.\n")

    try:
        while True:
            sensor_id = random.choice(SENSORES)
            mensaje = {
                "sensor_id": sensor_id,
                "temperatura": round(random.uniform(15.0, 38.0), 1),
            }
            producer.send(TOPIC, key=sensor_id, value=mensaje)
            producer.flush()
            print(f"[ENVIADO] {mensaje}")
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nProductor IoT detenido por el usuario.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
