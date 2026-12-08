"""Actividad 3 (Script A): Conteo en tiempo real de alertas por sensor con Spark.

Conecta Apache Spark Structured Streaming al topic `alertas-criticas` y muestra
en consola cada 5 segundos el total acumulado de alertas por `sensor_id`.

Ejecución recomendada:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_conteo.py
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_ALERTAS", "alertas-criticas")
STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
KAFKA_PACKAGE = os.getenv(
    "SPARK_KAFKA_PACKAGE",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("KafkaSparkConteoAlertas")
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
        .filter(col("sensor_id").isNotNull())
    )

    conteo_df = alertas_df.groupBy("sensor_id").count().orderBy(col("count").desc())

    query = (
        conteo_df.writeStream.format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .trigger(processingTime="5 seconds")
        .start()
    )

    print(
        f"Spark Conteo escuchando '{TOPIC}' ({BOOTSTRAP_SERVERS}) cada 5 segundos..."
    )
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\nDeteniendo consulta de conteo...")
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
