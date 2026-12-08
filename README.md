# Prácticas de Apache Kafka, MongoDB y Spark Structured Streaming

Repositorio con las tres actividades de procesamiento de flujos de datos en tiempo real usando **Apache Kafka (KRaft)**, **MongoDB** y **Apache Spark Structured Streaming**.

## Estructura del proyecto

```text
.
├── docker-compose.yml
├── requirements.txt
├── actividad1/
│   ├── productor_iot.py
│   └── consumidor_iot.py
├── actividad2/
│   ├── productor_sensor.py
│   ├── filtro_alertas.py
│   └── consumidor_mongodb.py
└── actividad3/
    ├── spark_conteo.py
    └── spark_ventana.py
```

## Qué hace cada script

### Actividad 1 — Enriquecimiento de Datos en Vuelo
- **`actividad1/productor_iot.py`**: Emite cada 2 segundos al topic `telemetria-iot` un JSON con `sensor_id` (`S-01` a `S-04`) y `temperatura` aleatoria entre 15 °C y 38 °C.
- **`actividad1/consumidor_iot.py`**: Lee mensajes de `telemetria-iot`, añade `ubicacion`, `responsable` (desde un diccionario de metadatos) y `timestamp` de recepción, e inserta cada documento en MongoDB (`iot_invernadero.telemetria_enriquecida`).

### Actividad 2 — Pipeline de Dos Topics
- **`actividad2/productor_sensor.py`**: Envía cada segundo al topic `telemetria-bruta` un JSON con `sensor_id`, `temperatura` (15–38 °C) y `timestamp` ISO-8601.
- **`actividad2/filtro_alertas.py`**: Consume `telemetria-bruta` y filtra los eventos; si `temperatura > 30`, re-publica el mensaje en `alertas-criticas`, de lo contrario lo descarta.
- **`actividad2/consumidor_mongodb.py`**: Lee únicamente del topic `alertas-criticas` e inserta cada alerta en MongoDB (`iot_invernadero.alertas_temperatura`).

### Actividad 3 — Análisis con Spark Structured Streaming
- **`actividad3/spark_conteo.py`**: Lee en tiempo real el topic `alertas-criticas` con PySpark y muestra en consola cada 5 segundos el conteo acumulado de alertas por sensor (`outputMode("complete")`).
- **`actividad3/spark_ventana.py`**: Lee `alertas-criticas`, usa `timestamp` como tiempo de evento con *watermark* de 30 segundos y calcula la temperatura media por sensor en ventanas deslizantes de 30 segundos actualizadas cada 10 segundos (`outputMode("update")`).

## Ejecución rápida

1. Levantar Kafka y MongoDB:
   ```bash
   docker compose up -d
   ```
2. Crear los topics:
   ```bash
   docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-iot
   docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-bruta
   docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic alertas-criticas
   ```
3. Instalar dependencias:
   ```bash
   pip install -r requirements.txt
   ```
4. Ejecutar cada actividad (en terminales separadas):
   - **Actividad 1:** `python actividad1/consumidor_iot.py` y `python actividad1/productor_iot.py`
   - **Actividad 2:** `python actividad2/consumidor_mongodb.py`, `python actividad2/filtro_alertas.py` y `python actividad2/productor_sensor.py`
   - **Actividad 3** (manteniendo activos `productor_sensor.py` y `filtro_alertas.py`):
     ```bash
     spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_conteo.py
     spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 actividad3/spark_ventana.py
     ```
