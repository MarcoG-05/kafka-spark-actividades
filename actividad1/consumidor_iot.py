"""Actividad 1: Consumidor IoT con enriquecimiento de datos en vuelo.

Consume mensajes del topic `telemetria-iot`, agrega metadatos del sensor
(ubicacion, responsable) y el timestamp de recepción, y guarda el documento
en MongoDB en la colección `telemetria_enriquecida`.
"""

from datetime import datetime
import json
import os
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC = os.getenv("KAFKA_TOPIC_IOT", "telemetria-iot")
GROUP_ID = os.getenv("KAFKA_GROUP_IOT", "grupo-enriquecimiento-iot")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "iot_invernadero")
MONGO_COLLECTION = "telemetria_enriquecida"

SENSORES_INFO = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}


def main() -> None:
    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client[MONGO_DB][MONGO_COLLECTION]

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(
        f"Consumidor IoT escuchando '{TOPIC}' -> MongoDB {MONGO_DB}.{MONGO_COLLECTION}"
    )
    print("Presiona Ctrl+C para detener.\n")

    try:
        for mensaje in consumer:
            dato = mensaje.value
            sensor_id = dato.get("sensor_id")
            meta = SENSORES_INFO.get(
                sensor_id,
                {"ubicacion": "Desconocida", "responsable": "Sin asignar"},
            )

            documento = {
                "sensor_id": sensor_id,
                "temperatura": dato.get("temperatura"),
                "ubicacion": meta["ubicacion"],
                "responsable": meta["responsable"],
                "timestamp": datetime.now().isoformat(timespec="seconds"),
            }

            coleccion.insert_one(documento.copy())
            total = coleccion.count_documents({})
            print(f"[GUARDADO #{total}] {documento}")
    except KeyboardInterrupt:
        print("\nConsumidor IoT detenido por el usuario.")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
