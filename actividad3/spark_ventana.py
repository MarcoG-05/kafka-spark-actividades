"""Actividad 3 (Script B): Temperatura media por ventana deslizante con Spark.

Conecta Apache Spark Structured Streaming al topic `alertas-criticas`, convierte
el `timestamp` del evento y calcula la temperatura media por `sensor_id` en una
ventana deslizante de 30 segundos actualizada cada 10 segundos (watermark de 30s).

Ejecución recomendada:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_ventana.py
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as spark_round, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_ALERTAS", "alertas-criticas")
STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "latest")
KAFKA_PACKAGE = os.getenv(
    "SPARK_KAFKA_PACKAGE",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("KafkaSparkVentanaTemperatura")
        .master("local[2]")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    esquema_alerta = StructType(
        [
            StructField("sensor_id", StringType(), True),
            StructField("temperatura", DoubleType(), True),
            StructField("timestamp", StringType(), True),
        ]
    )

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .load()
    )

    alertas_df = (
        kafka_df.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), esquema_alerta).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
        .filter(col("sensor_id").isNotNull() & col("event_time").isNotNull())
    )

    ventana_df = (
        alertas_df.withWatermark("event_time", "30 seconds")
        .groupBy(
            window(col("event_time"), "30 seconds", "10 seconds"),
            col("sensor_id"),
        )
        .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))
    )

    query = (
        ventana_df.writeStream.format("console")
        .outputMode("update")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    print(
        f"Spark Ventana (30s / slide 10s / watermark 30s) escuchando '{TOPIC}'..."
    )
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nDeteniendo consulta por ventana...")
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
