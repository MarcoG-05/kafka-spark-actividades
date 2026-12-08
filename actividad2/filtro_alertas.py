"""Actividad 2: Microservicio filtro de alertas críticas (Consumer + Producer).

Lee mensajes del topic `telemetria-bruta`. Si la temperatura supera los 30 °C,
re-publica el mensaje en el topic `alertas-criticas`; en caso contrario, lo descarta.
"""

import json
import os
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC_ENTRADA = os.getenv("KAFKA_TOPIC_BRUTA", "telemetria-bruta")
TOPIC_SALIDA = os.getenv("KAFKA_TOPIC_ALERTAS", "alertas-criticas")
GROUP_ID = os.getenv("KAFKA_GROUP_FILTRO", "grupo-filtro-alertas")
UMBRAL_TEMPERATURA = 30.0


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC_ENTRADA,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    print(
        f"Filtro de alertas activo: '{TOPIC_ENTRADA}' -> '{TOPIC_SALIDA}' "
        f"(umbral > {UMBRAL_TEMPERATURA} °C)"
    )
    print("Presiona Ctrl+C para detener.\n")

    try:
        for mensaje in consumer:
            dato = mensaje.value
            temperatura = float(dato.get("temperatura", 0.0))
            sensor_id = str(dato.get("sensor_id", "DESCONOCIDO"))

            if temperatura > UMBRAL_TEMPERATURA:
                producer.send(TOPIC_SALIDA, key=sensor_id, value=dato)
                producer.flush()
                print(f"[ALERTA > 30°C -> REENVIADA] {dato}")
            else:
                print(f"[DESCARTADA <= 30°C] {dato}")
    except KeyboardInterrupt:
        print("\nFiltro de alertas detenido por el usuario.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
