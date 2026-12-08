"""Actividad 2: Consumidor de alertas críticas hacia MongoDB.

Lee exclusivamente del topic `alertas-criticas` e inserta cada registro en
MongoDB dentro de la colección `alertas_temperatura`.
"""

import json
import os
from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC = os.getenv("KAFKA_TOPIC_ALERTAS", "alertas-criticas")
GROUP_ID = os.getenv("KAFKA_GROUP_MONGO", "grupo-mongo-alertas")

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "iot_invernadero")
MONGO_COLLECTION = "alertas_temperatura"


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
        f"Consumidor MongoDB escuchando '{TOPIC}' -> {MONGO_DB}.{MONGO_COLLECTION}"
    )
    print("Presiona Ctrl+C para detener.\n")

    try:
        for mensaje in consumer:
            dato = mensaje.value
            coleccion.insert_one(dato.copy())
            total = coleccion.count_documents({})
            print(f"[ALERTA GUARDADA #{total}] {dato}")
    except KeyboardInterrupt:
        print("\nConsumidor MongoDB detenido por el usuario.")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()
