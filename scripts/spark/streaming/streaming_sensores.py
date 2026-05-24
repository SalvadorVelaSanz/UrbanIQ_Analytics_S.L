"""
streaming_sensores.py
=====================
Spark Structured Streaming — Pipeline ETL en tiempo real (VERSIÓN DE PRODUCCIÓN)
UrbanIQ Analytics S.L. — Plataforma de Datos de Sevilla

Esta es la versión de producción. Para ejecuciones de prueba con datos
inmediatos, ver `streaming_sensores_2min.py`.

DIFERENCIAS RESPECTO A streaming_sensores_2min.py:
  · Ventanas de agregación HDFS:    1 hora      (2min: 2 minutos)
  · Congestión sostenida:           10 minutos  (2min: 2 minutos)
  · PM2.5 episodio prolongado:      3 horas     (2min: 2 minutos)
  · Trigger de escritura HDFS:      5 minutos   (2min: 30 segundos)
  · Trigger de alertas inmediatas:  20 segundos (2min: 15 segundos)
  · Trigger de alertas watermark:   30 segundos (2min: 20 segundos)
  · Trigger de cruces:              20 segundos (2min: 15 segundos)
  · Watermarks aumentados consistentemente con las ventanas mayores.

Fases del pipeline (§5.1):
  Fase 1 — Validación (imposibles / errores técnicos / alertas operativas)
  Fase 2 — Derivación de métricas [solo tráfico, ventana 60s]
  Fase 3a — Anomalías sostenidas (10 min congestión / 3 h PM2.5)
  Fase 3b — Alertas operativas inmediatas
  Fase 3c — 6 cruces de enriquecimiento con contexto API
  Fase 3d — Agregación 1 hora → HDFS /procesado/sensores/

Destinos de escritura:
  Elasticsearch → alertas-sensores      (alertas + errores técnicos)
  Elasticsearch → conocimiento-enriquecido (cruces 1, 2, 3, 4, 5, 6)
  HDFS          → /errores/{agua,electrico}/
  HDFS          → /procesado/sensores/{trafico,electrico,agua,contaminacion,ruido}/

Optimización de queries (10 en total — idéntico al 2min):
  · Todas las alertas unidas en dos queries (inmediatas + con watermark → ES)
  · Todos los cruces unidos en una sola query (union → ES)
  · Errores: 2 queries independientes (rutas HDFS distintas)
  · Agregaciones: 5 queries independientes (rutas HDFS distintas)
  · 6 cruces de enriquecimiento (1 query unificada → ES)
  · foreachBatch sin isEmpty(): evita job extra en executors que accede al
    state store en HDFS y puede matar la query con UnknownHostException

Aviso sobre los eventos críticos programados de los sensores:
  - sensor_trafico.py inyecta velocidad <2 km/h durante 4 min cada 10 min.
    Con la ventana sostenida de 10 min de producción, eso NO basta para
    que `congestion_critica_sostenida` se dispare de forma fiable: una
    ventana de 10 min rara vez caerá íntegramente dentro de un episodio
    de 4 min. Para verlo en demo, cambia DURACION_EVENTO_S a 720s (12 min)
    e INTERVALO_EVENTOS_S a 1800s (30 min) en sensor_trafico.py.
  - sensor_contaminacion.py inyecta PM2.5 alto durante 4 min cada 10 min.
    Con la ventana de 3 h de producción, esos episodios cortos no dispararán
    `pm25_episodio_prolongado`. En un sistema real con sensores físicos los
    episodios de 3 h ocurren de forma natural; para verlo en demo, alarga
    también DURACION_EVENTO_S en sensor_contaminacion.py o usa el script
    `streaming_sensores_2min.py`.

Ejecución (desde dentro del contenedor spark-master):
  spark-submit \\
    --master spark://spark-master:7077 \\
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \\
    --conf spark.executor.memory=512m \\
    --conf spark.cores.max=2 \\
    streaming_sensores.py
"""

import json
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window,
    avg, sum as spark_sum, max as spark_max, min as spark_min,
    lit, hour, when, abs as spark_abs, broadcast,
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType,
)

# ─────────────────────────────────────────────
# 0. CONFIGURACIÓN
# ─────────────────────────────────────────────

KAFKA_BROKERS   = "kafka-broker-1:9092,kafka-broker-2:9092"
HDFS_BASE       = "hdfs://namenode:9000"
ES_HOST         = "http://elasticsearch:9200"

HDFS_ULTIMA_HORA    = f"{HDFS_BASE}/procesado/apis/ultima_hora"
HDFS_SENSORES       = f"{HDFS_BASE}/procesado/sensores"
HDFS_ERRORES        = f"{HDFS_BASE}/errores"
HDFS_CHECKPOINTS    = f"{HDFS_BASE}/checkpoints"

# Índices Elasticsearch — leídos por Grafana vía datasource ES
ES_IDX_ALERTAS      = "alertas-sensores"        # Panel de alertas operativas
ES_IDX_ENRIQUECIDO  = "conocimiento-enriquecido" # Paneles temáticos en tiempo real

# Umbrales de validación (§5.1)
UMBRAL_TRAFICO_CONGESTION_CRITICA   = 95.0
UMBRAL_TRAFICO_CONGESTION_CRUCE1    = 50.0   # ver nota en doc: 50 = clasificación contextual amplia
UMBRAL_PM25_ALERTA                  = 50.0
UMBRAL_RUIDO_NOCTURNO               = 65.0
UMBRAL_PRESION_FUGA                 = 1.5
UMBRAL_CAUDAL_FUGA                  = 200.0
UMBRAL_PH_MIN                       = 6.5
UMBRAL_PH_MAX                       = 8.5
UMBRAL_CONSUMO_KW_ALTO              = 800.0
UMBRAL_CONSUMO_KW_CRUCE4            = 600.0   # umbral del Cruce 4 (eléctrico + temp/humedad)
UMBRAL_TENSION_BAJA_ALERTA          = 215.0
UMBRAL_TENSION_OP_MIN               = 200.0
UMBRAL_TENSION_OP_MAX               = 250.0
UMBRAL_FREQ_MIN                     = 49.0
UMBRAL_FREQ_MAX                     = 51.0
VELOCIDAD_LIBRE_KMH                 = 50.0


# ─────────────────────────────────────────────
# 1. SPARKSESSION
# ─────────────────────────────────────────────

spark = SparkSession.builder \
    .appName("UrbanIQ-Streaming-Sensores") \
    .config("spark.sql.session.timeZone", "Europe/Madrid") \
    .config("spark.sql.streaming.checkpointLocation", HDFS_CHECKPOINTS) \
    .config("spark.sql.debug.maxToStringFields", "1000") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.default.parallelism", "2") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.streaming.stateStore.compression.codec", "lz4") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .config("spark.hadoop.dfs.replication", "1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# ─────────────────────────────────────────────
# 2. SCHEMAS JSON (uno por topic Kafka)
# ─────────────────────────────────────────────

schema_trafico = StructType([
    StructField("id_sensor",     StringType()),
    StructField("zona",          StringType()),
    StructField("interseccion",  StringType()),
    StructField("vehiculos_10s", IntegerType()),
    StructField("velocidad_kmh", DoubleType()),
    StructField("timestamp",     StringType()),
])

schema_agua = StructType([
    StructField("id_sensor",    StringType()),
    StructField("zona",         StringType()),
    StructField("presion_bar",  DoubleType()),
    StructField("caudal_lts_s", DoubleType()),
    StructField("ph",           DoubleType()),
    StructField("timestamp",    StringType()),
])

schema_contaminacion = StructType([
    StructField("id_sensor", StringType()),
    StructField("zona",      StringType()),
    StructField("co",        DoubleType()),
    StructField("no",        DoubleType()),
    StructField("no2",       DoubleType()),
    StructField("o3",        DoubleType()),
    StructField("so2",       DoubleType()),
    StructField("nh3",       DoubleType()),
    StructField("pm2_5",     DoubleType()),
    StructField("pm10",      DoubleType()),
    StructField("timestamp", StringType()),
])

schema_electrico = StructType([
    StructField("id_sensor",     StringType()),
    StructField("zona",          StringType()),
    StructField("tipo_zona",     StringType()),
    StructField("consumo_kw",    DoubleType()),
    StructField("tension_v",     DoubleType()),
    StructField("frecuencia_hz", DoubleType()),
    StructField("timestamp",     StringType()),
])

schema_ruido = StructType([
    StructField("id_sensor",   StringType()),
    StructField("zona",        StringType()),
    StructField("leq_30s_db",  DoubleType()),
    StructField("timestamp",   StringType()),
])


# ─────────────────────────────────────────────
# 3. CONTEXTO ESTÁTICO — APIs (última hora)
#    §5.1.1: cargado en memoria en cada nodo.
#    Se actualiza al relanzar el job cada hora.
# ─────────────────────────────────────────────

def cargar_api_estatica(subcarpeta: str):
    """Lee el último valor de una API desde HDFS como DataFrame estático."""
    try:
        return (
            spark.read
            .option("multiline", "false")
            .json(f"{HDFS_ULTIMA_HORA}/{subcarpeta}/")
        )
    except Exception:
        return spark.createDataFrame([], StructType([StructField("_placeholder", StringType())]))

df_openmeteo_ultimo   = cargar_api_estatica("openmeteo")
df_ree_ultimo         = cargar_api_estatica("ree_precio")
df_openweather_ultimo = cargar_api_estatica("openweather")


# ─────────────────────────────────────────────
# 4. LECTURA DE KAFKA + PARSEO JSON
# ─────────────────────────────────────────────

def leer_topic(topic: str):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

def parsear(df_raw, schema, topic_nombre: str):
    return (
        df_raw
        .select(from_json(col("value").cast("string"), schema).alias("d"))
        .select("d.*")
        .filter(col("timestamp").isNotNull() & col("id_sensor").isNotNull())
        .withColumn("timestamp", to_timestamp(col("timestamp")))
    )

raw_trafico       = leer_topic("sensores-trafico")
raw_agua          = leer_topic("sensores-agua")
raw_contaminacion = leer_topic("sensores-contaminacion")
raw_electrico     = leer_topic("sensores-electrico")
raw_ruido         = leer_topic("sensores-ruido")

df_trafico_raw       = parsear(raw_trafico,       schema_trafico,       "trafico")
df_agua_raw          = parsear(raw_agua,           schema_agua,          "agua")
df_contaminacion_raw = parsear(raw_contaminacion,  schema_contaminacion, "contaminacion")
df_electrico_raw     = parsear(raw_electrico,      schema_electrico,     "electrico")
df_ruido_raw         = parsear(raw_ruido,          schema_ruido,         "ruido")


# ─────────────────────────────────────────────
# 5. FASE 1 — VALIDACIÓN (§5.1)
# ─────────────────────────────────────────────

# ── TRÁFICO ──────────────────────────────────
df_trafico_valido = df_trafico_raw.filter(
    (col("vehiculos_10s") >= 0) & (col("velocidad_kmh") >= 0)
)

# ── AGUA ─────────────────────────────────────
df_agua_sin_imposibles = df_agua_raw.filter(col("presion_bar") > 0)

df_agua_errores = df_agua_sin_imposibles.filter(
    (col("caudal_lts_s") < 0) |
    (col("caudal_lts_s") > 500) |
    (col("ph") < 0) |
    (col("ph") > 14)
).withColumn("tipo_error",  lit("sensor_agua")) \
 .withColumn("tipo_alerta", lit("error_tecnico_agua")) \
 .withColumn("severidad",   lit("ERROR")) \
 .withColumn("ts_alerta",   F.current_timestamp())

df_agua_valido = df_agua_sin_imposibles.filter(
    (col("caudal_lts_s") >= 0) &
    (col("caudal_lts_s") <= 500) &
    (col("ph") >= 0) &
    (col("ph") <= 14)
)

# ── CONTAMINACIÓN ────────────────────────────
df_contaminacion_valido = df_contaminacion_raw.filter(
    (col("pm2_5") >= 0)  & (col("pm2_5")  <= 500) &
    (col("no2")  >= 0)   & (col("no2")    <= 500) &
    (col("co")   >= 0)   & (col("co")     <= 10000) &
    (col("o3")   >= 0)   & (col("o3")     <= 500) &
    (col("no")   >= 0)   & (col("no")     <= 500) &
    (col("so2")  >= 0)   & (col("so2")    <= 500) &
    (col("nh3")  >= 0)   & (col("nh3")    <= 200) &
    (col("pm10") >= 0)   & (col("pm10")   <= 1000)
)

# ── ELÉCTRICO ────────────────────────────────
df_electrico_errores = df_electrico_raw.filter(
    (col("consumo_kw") < 0)   | (col("consumo_kw") > 1000) |
    (col("tension_v")  < UMBRAL_TENSION_OP_MIN) | (col("tension_v") > UMBRAL_TENSION_OP_MAX) |
    (col("frecuencia_hz") < UMBRAL_FREQ_MIN) | (col("frecuencia_hz") > UMBRAL_FREQ_MAX)
).withColumn("tipo_error",  lit("sensor_electrico")) \
 .withColumn("tipo_alerta", lit("error_tecnico_electrico")) \
 .withColumn("severidad",   lit("ERROR")) \
 .withColumn("ts_alerta",   F.current_timestamp())

df_electrico_valido = df_electrico_raw.filter(
    (col("consumo_kw") >= 0)  & (col("consumo_kw") <= 1000) &
    (col("tension_v")  >= UMBRAL_TENSION_OP_MIN) & (col("tension_v") <= UMBRAL_TENSION_OP_MAX) &
    (col("frecuencia_hz") >= UMBRAL_FREQ_MIN) & (col("frecuencia_hz") <= UMBRAL_FREQ_MAX)
)

# ── RUIDO ────────────────────────────────────
df_ruido_valido = df_ruido_raw.filter(
    (col("leq_30s_db") >= 0) & (col("leq_30s_db") <= 140)
)


# ─────────────────────────────────────────────
# 6. FASE 2 — DERIVACIÓN TRÁFICO (§5.1 Fase 2)
#    Ventana deslizante de 60s con paso 10s — independiente de las
#    ventanas de agregación horaria; sirve para alimentar el Cruce 1
#    (clasificación contextual de congestión por meteorología).
# ─────────────────────────────────────────────

df_trafico_derivado = (
    df_trafico_valido
    .withWatermark("timestamp", "2 minutes")
    .groupBy(
        window("timestamp", "60 seconds", "10 seconds"),
        "id_sensor", "zona", "interseccion"
    )
    .agg(
        spark_sum("vehiculos_10s").alias("vehiculos_min"),
        avg("velocidad_kmh").alias("velocidad_media_kmh")
    )
    .withColumn(
        "congestion_pct",
        (lit(1) - col("velocidad_media_kmh") / lit(VELOCIDAD_LIBRE_KMH)) * lit(100)
    )
    .filter(col("congestion_pct").between(0, 100))
    .withColumn("timestamp", col("window.end"))
    .drop("window")
)


# ─────────────────────────────────────────────
# 7. FASE 3a — ANOMALÍAS SOSTENIDAS (§5.1)
# ─────────────────────────────────────────────

# Ventana de 10 min directamente sobre los datos crudos validados (un solo
# nivel de agregación). Equivalente semánticamente al anterior
# "min(congestion_pct) > 95 sostenido", pero evita la doble agregación
# encadenada con watermark de Spark Structured Streaming, que en chained
# aggregations en modo append no termina de cerrar las ventanas del segundo
# nivel.
#
# Matemática: si la velocidad media en 10 min es < 2.5 km/h, entonces
# (1 - 2.5/50)*100 = 95, y por tanto congestion_10min_pct > 95 → alerta.
df_congestion_sostenida = (
    df_trafico_valido
    .withWatermark("timestamp", "5 minutes")
    .groupBy(window("timestamp", "10 minutes"), "id_sensor", "zona")
    .agg(avg("velocidad_kmh").alias("velocidad_media_10min"))
    .withColumn(
        "congestion_10min_pct",
        (lit(1) - col("velocidad_media_10min") / lit(VELOCIDAD_LIBRE_KMH)) * lit(100)
    )
    .filter(col("congestion_10min_pct") > UMBRAL_TRAFICO_CONGESTION_CRITICA)
    .withColumn("timestamp",    col("window.end"))
    .drop("window")
    .withColumn("tipo_alerta",  lit("congestion_critica_sostenida"))
    .withColumn("descripcion",  F.concat(lit("Congestión crítica sostenida en "), col("zona")))
    .withColumn("severidad",    lit("CRITICA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)


# Episodio de contaminación prolongado: PM2.5 > 50 µg/m³ sostenido durante
# 3 horas (cualquier mínimo de la ventana por encima del umbral implica
# que toda la ventana ha estado en episodio). Mismo patrón de un solo
# nivel de agregación.
df_pm25_sostenido = (
    df_contaminacion_valido
    .withWatermark("timestamp", "15 minutes")
    .groupBy(window("timestamp", "3 hours"), "id_sensor", "zona")
    .agg(spark_min("pm2_5").alias("pm25_minimo"))
    .filter(col("pm25_minimo") > UMBRAL_PM25_ALERTA)
    .withColumn("tipo_alerta",  lit("pm25_episodio_prolongado"))
    .withColumn("descripcion",  F.concat(lit("Episodio de contaminación PM2.5 prolongado en "), col("zona")))
    .withColumn("severidad",    lit("ALTA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)


# ─────────────────────────────────────────────
# 8. FASE 3b — ALERTAS OPERATIVAS INMEDIATAS (§5.1)
# ─────────────────────────────────────────────

df_alerta_ph = (
    df_agua_valido
    .filter((col("ph") < UMBRAL_PH_MIN) | (col("ph") > UMBRAL_PH_MAX))
    .withColumn("tipo_alerta",  lit("alerta_sanitaria_ph"))
    .withColumn("descripcion",  F.concat(lit("Agua fuera de rango pH saludable en "), col("zona")))
    .withColumn("severidad",    lit("ALTA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)

df_alerta_presion = (
    df_agua_valido
    .filter(col("presion_bar") < UMBRAL_PRESION_FUGA)
    .withColumn("tipo_alerta",  lit("presion_baja"))
    .withColumn("descripcion",  F.concat(lit("Presión baja en red de agua — zona "), col("zona")))
    .withColumn("severidad",    lit("CRITICA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)

df_alerta_fuga = (
    df_agua_valido
    .filter(
        (col("presion_bar") < UMBRAL_PRESION_FUGA) &
        (col("caudal_lts_s") > UMBRAL_CAUDAL_FUGA)
    )
    .withColumn("tipo_alerta",  lit("fuga_activa_confirmada"))
    .withColumn("descripcion",  F.concat(lit("FUGA ACTIVA confirmada por dos métricas — zona "), col("zona")))
    .withColumn("severidad",    lit("EMERGENCIA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)

df_alerta_ruido = (
    df_ruido_valido
    .filter(
        (col("leq_30s_db") > UMBRAL_RUIDO_NOCTURNO) &
        ((hour(col("timestamp")) >= 23) | (hour(col("timestamp")) < 7))
    )
    .withColumn("tipo_alerta",  lit("ruido_nocturno_excesivo"))
    .withColumn("descripcion",  F.concat(lit("Ruido nocturno excesivo en zona "), col("zona")))
    .withColumn("severidad",    lit("MEDIA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)

df_alerta_tension = (
    df_electrico_valido
    .filter(
        (col("tension_v") >= UMBRAL_TENSION_OP_MIN) &
        (col("tension_v") < UMBRAL_TENSION_BAJA_ALERTA)
    )
    .withColumn("tipo_alerta",  lit("tension_baja_red"))
    .withColumn("descripcion",  F.concat(lit("Tensión en límite inferior operativo — zona "), col("zona")))
    .withColumn("severidad",    lit("ALTA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)

df_alerta_consumo = (
    df_electrico_valido
    .filter(col("consumo_kw") > UMBRAL_CONSUMO_KW_ALTO)
    .withColumn("tipo_alerta",  lit("consumo_electrico_alto"))
    .withColumn("descripcion",  F.concat(lit("Consumo eléctrico anormalmente alto — zona "), col("zona")))
    .withColumn("severidad",    lit("MEDIA"))
    .withColumn("ts_alerta",    F.current_timestamp())
)


# ─────────────────────────────────────────────
# 9. FASE 3c — CRUCES DE ENRIQUECIMIENTO (§5.1.1)
# ─────────────────────────────────────────────

WEATHERCODES_LLUVIA    = [61, 63, 65, 80, 81, 82]
WEATHERCODES_TORMENTA  = [95]
WEATHERCODES_NIEBLA    = [45, 48]
WEATHERCODES_DESPEJADO = [0]
WEATHERCODES_VARIABLE  = [1, 2, 3]

# ── CRUCE 1: Tráfico + Open-Meteo ────────────────────────────────────────
if "precipitation" in df_openmeteo_ultimo.columns:
    df_cruce1 = (
        df_trafico_derivado
        .filter(col("congestion_pct") > UMBRAL_TRAFICO_CONGESTION_CRUCE1)
        .join(
            broadcast(df_openmeteo_ultimo.select("precipitation", "weathercode")),
            how="cross"
        )
        .withColumn(
            "clasificacion_congestion",
            when(
                (col("precipitation") > 0) & col("weathercode").isin(WEATHERCODES_LLUVIA),
                "congestion_lluvia"
            ).when(
                (col("precipitation") > 0) & col("weathercode").isin(WEATHERCODES_TORMENTA),
                "congestion_tormenta"
            ).when(
                (col("precipitation") == 0) & col("weathercode").isin(WEATHERCODES_NIEBLA),
                "congestion_niebla"
            ).when(
                (col("precipitation") == 0) & col("weathercode").isin(WEATHERCODES_DESPEJADO),
                "congestion_anom_despejado"
            ).when(
                (col("precipitation") == 0) & col("weathercode").isin(WEATHERCODES_VARIABLE),
                "congestion_anom_variable"
            ).otherwise("congestion_sin_clasificar")
        )
        .withColumn("fuente", lit("cruce1_trafico_meteo"))
    )
else:
    df_cruce1 = df_trafico_derivado.withColumn("clasificacion_congestion", lit("sin_datos_meteo")) \
                                    .withColumn("fuente", lit("cruce1_trafico_meteo"))



# ── CRUCE 2: Ruido + Open-Meteo (temperatura nocturna) ───────────────────
if "temperature_2m" in df_openmeteo_ultimo.columns:
    df_cruce2 = (
        df_ruido_valido
        .filter(
            (col("leq_30s_db") > UMBRAL_RUIDO_NOCTURNO) &
            ((hour(col("timestamp")) >= 23) | (hour(col("timestamp")) < 7))
        )
        .join(
            broadcast(df_openmeteo_ultimo.select("temperature_2m")),
            how="cross"
        )
        .withColumn(
            "clasificacion_ruido",
            when(col("temperature_2m") > 25,              "ocio_esperado_calor")
            .when(col("temperature_2m").between(18, 25),  "contexto_termico_ambiguo")
            .otherwise("ruido_anom_sin_causa_climatica")
        )
        .withColumn(
            "severidad",
            when(col("temperature_2m") > 25,             "INFORMATIVA")
            .when(col("temperature_2m").between(18, 25), "INFORMATIVA")
            .otherwise("ALTA")
        )
        .withColumn("fuente", lit("cruce2_ruido_temperatura"))
    )
else:
    df_cruce2 = df_ruido_valido.withColumn("clasificacion_ruido", lit("sin_datos_meteo")) \
                                .withColumn("fuente", lit("cruce2_ruido_temperatura"))

# ── CRUCE 3: Eléctrico + REE (precio €/MWh) ──────────────────────────────
if "precio_mwh" in df_ree_ultimo.columns:
    df_cruce3 = (
        df_electrico_valido
        .join(
            broadcast(df_ree_ultimo.select("precio_mwh")),
            how="cross"
        )
        .withColumn("consumo_mw",     col("consumo_kw") / lit(1000))
        .withColumn("coste_eur_hora", col("consumo_mw") * col("precio_mwh"))
        .withColumn(
            "clasificacion_economica",
            when(
                (col("consumo_kw") > UMBRAL_CONSUMO_KW_ALTO) & (col("precio_mwh") > 100),
                "impacto_economico_anom"
            ).when(
                (col("consumo_kw") > UMBRAL_CONSUMO_KW_ALTO) & (col("precio_mwh") <= 100),
                "consumo_alto_precio_bajo"
            ).otherwise("situacion_controlada")
        )
        .withColumn("fuente", lit("cruce3_electrico_ree"))
    )
else:
    df_cruce3 = df_electrico_valido.withColumn("clasificacion_economica", lit("sin_datos_ree")) \
                                    .withColumn("fuente", lit("cruce3_electrico_ree"))

# ── CRUCE 4: Eléctrico + Open-Meteo (temperatura + humedad) ──────────────
if "temperature_2m" in df_openmeteo_ultimo.columns and "relativehumidity_2m" in df_openmeteo_ultimo.columns:
    df_cruce4 = (
        df_electrico_valido
        .filter(col("consumo_kw") > UMBRAL_CONSUMO_KW_CRUCE4)
        .join(
            broadcast(df_openmeteo_ultimo.select("temperature_2m", "relativehumidity_2m")),
            how="cross"
        )
        .withColumn(
            "clasificacion_consumo",
            when(
                (col("temperature_2m") > 35) & (col("relativehumidity_2m") > 60),
                "consumo_esperado_calor_humedo"
            ).when(
                (col("temperature_2m") > 35) & (col("relativehumidity_2m") <= 60),
                "consumo_esperado_calor_seco"
            ).otherwise("consumo_anom_sin_causa_climatica")
        )
        .withColumn(
            "severidad",
            when(col("temperature_2m") > 35, "INFORMATIVA")
            .otherwise("ALTA")
        )
        .withColumn("fuente", lit("cruce4_electrico_temperatura"))
    )
else:
    df_cruce4 = df_electrico_valido.withColumn("clasificacion_consumo", lit("sin_datos_meteo")) \
                                    .withColumn("fuente", lit("cruce4_electrico_temperatura"))

# ── CRUCE 5: Contaminación + OpenWeather AQ + Open-Meteo (viento) ────────
if "pm2_5" in df_openweather_ultimo.columns and "winddirection_10m" in df_openmeteo_ultimo.columns:
    df_cruce5 = (
        df_contaminacion_valido
        .join(
            broadcast(df_openweather_ultimo.select(
                col("pm2_5").alias("ow_pm2_5"),
                col("no2").alias("ow_no2")
            )),
            how="cross"
        )
        .join(
            broadcast(df_openmeteo_ultimo.select("winddirection_10m")),
            how="cross"
        )
        .withColumn(
            "diff_pm25_abs",
            spark_abs(col("pm2_5") - col("ow_pm2_5"))
        )
        .withColumn(
            "diff_no2_abs",
            spark_abs(col("no2") - col("ow_no2"))
        )
        .withColumn(
            "clasificacion_contaminacion",
            when(
                (col("diff_pm25_abs") <= 15) & (col("diff_no2_abs") <= 15),
                "lecturas_coherentes"
            ).when(
                (col("diff_pm25_abs") > 15) & col("winddirection_10m").between(180, 360),
                "discrepancia_posible_evento_local_viento"
            ).otherwise("discrepancia_posible_sensor_defectuoso")
        )
        .withColumn("fuente", lit("cruce5_contaminacion_openweather"))
    )
else:
    df_cruce5 = df_contaminacion_valido.withColumn("clasificacion_contaminacion", lit("sin_datos_api")) \
                                        .withColumn("fuente", lit("cruce5_contaminacion_openweather"))

# ── CRUCE 6: Agua + Open-Meteo (temperatura) ─────────────────────────────
if "temperature_2m" in df_openmeteo_ultimo.columns:
    df_cruce6 = (
        df_agua_valido
        .filter(col("presion_bar") < UMBRAL_PRESION_FUGA)
        .join(
            broadcast(df_openmeteo_ultimo.select("temperature_2m")),
            how="cross"
        )
        .withColumn(
            "clasificacion_presion",
            when(
                (col("temperature_2m") > 35) & (col("caudal_lts_s") <= UMBRAL_CAUDAL_FUGA),
                "caida_esperada_calor"
            ).when(
                (col("caudal_lts_s") > UMBRAL_CAUDAL_FUGA) & (col("temperature_2m") <= 35),
                "rotura_confirmada_sin_calor"
            ).when(
                (col("caudal_lts_s") > UMBRAL_CAUDAL_FUGA) & (col("temperature_2m") > 35),
                "fuga_probable_incluso_con_calor"
            ).otherwise("presion_baja_causa_indeterminada")
        )
        .withColumn(
            "severidad",
            when(col("clasificacion_presion") == "caida_esperada_calor", "INFORMATIVA")
            .otherwise("CRITICA")
        )
        .withColumn("fuente", lit("cruce6_agua_temperatura"))
    )
else:
    df_cruce6 = df_agua_valido.withColumn("clasificacion_presion", lit("sin_datos_meteo")) \
                               .withColumn("fuente", lit("cruce6_agua_temperatura"))


# ─────────────────────────────────────────────
# 10. FASE 3d — AGREGACIÓN HORARIA → HDFS (§5.1)
#
# Las agregaciones HDFS contienen SOLO métricas del sensor (datos validados).
# El enriquecimiento con APIs (cruces 1-6) va a ES conocimiento-enriquecido,
# no a HDFS. Esto es correcto por diseño:
#   · HDFS → estadísticas puras por zona/hora para análisis batch
#   · ES   → contexto urbano enriquecido para dashboards en tiempo real
#
# Las agregaciones operan sobre los datos crudos validados (df_*_valido)
# en lugar de sobre dataframes derivados/enriquecidos. Esto evita la
# doble agregación encadenada con watermark, que en modo append retrasa
# o impide el cierre de las ventanas del segundo nivel.
# ─────────────────────────────────────────────

df_trafico_hora = (
    df_trafico_valido
    .withWatermark("timestamp", "5 minutes")
    .groupBy(window("timestamp", "1 hour"), "zona")
    .agg(
        avg("velocidad_kmh").alias("velocidad_media_hora"),
        spark_sum("vehiculos_10s").alias("vehiculos_hora")
    )
    .withColumn(
        "congestion_media_hora",
        (lit(1) - col("velocidad_media_hora") / lit(VELOCIDAD_LIBRE_KMH)) * lit(100)
    )
    .withColumn("hora_local", col("window.start"))
    .drop("window")
)

df_electrico_hora = (
    df_electrico_valido
    .withWatermark("timestamp", "5 minutes")
    .groupBy(window("timestamp", "1 hour"), "zona")
    .agg(
        avg("consumo_kw").alias("consumo_medio_kw"),
        spark_max("consumo_kw").alias("consumo_max_kw"),
        avg("tension_v").alias("tension_media_v"),
    )
    .withColumn("hora_local", col("window.start"))
    .drop("window")
)

df_agua_hora = (
    df_agua_valido
    .withWatermark("timestamp", "5 minutes")
    .groupBy(window("timestamp", "1 hour"), "zona")
    .agg(
        avg("presion_bar").alias("presion_media_bar"),
        spark_min("presion_bar").alias("presion_min_bar"),
        avg("caudal_lts_s").alias("caudal_medio_lts_s"),
        avg("ph").alias("ph_medio"),
    )
    .withColumn("hora_local", col("window.start"))
    .drop("window")
)

df_contaminacion_hora = (
    df_contaminacion_valido
    .withWatermark("timestamp", "5 minutes")
    .groupBy(window("timestamp", "1 hour"), "zona")
    .agg(
        avg("pm2_5").alias("pm2_5_medio"),
        avg("no2").alias("no2_medio"),
        spark_max("co").alias("co_max"),
    )
    .withColumn("hora_local", col("window.start"))
    .drop("window")
)

# Ruido — media energética logarítmica leq_1h_db = 10 * log10((1/n) * Σ 10^(leq/10))
# Norma ISO 1996: no se puede promediar dB directamente con avg().
df_ruido_hora = (
    df_ruido_valido
    .withWatermark("timestamp", "5 minutes")
    .groupBy(window("timestamp", "1 hour"), "zona")
    .agg(
        avg(F.pow(lit(10), col("leq_30s_db") / lit(10))).alias("media_lineal")
    )
    .withColumn("leq_1h_db", lit(10) * F.log10(col("media_lineal")))
    .drop("media_lineal")
    .withColumn("hora_local", col("window.start"))
    .drop("window")
)


# ─────────────────────────────────────────────
# 11. FUNCIONES DE ESCRITURA
# ─────────────────────────────────────────────

import urllib.request as _urllib_req
from datetime import datetime, timezone as _tz


def union_dfs(dfs: list):
    """Une una lista de DataFrames con allowMissingColumns=True."""
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)


def escribir_en_es(indice: str):
    """
    Escribe un batch en Elasticsearch via Bulk API.
    foreachBatch corre en el driver (Python), por lo que toJSON().collect()
    es seguro: los volúmenes de sensores sintéticos son pequeños por batch.

    Añade @timestamp a cada documento para que Grafana pueda hacer consultas
    temporales. Grafana datasource tiene timeField: "@timestamp".
    Prioridad: ts_alerta (alertas) > timestamp (sensor) > momento de ingesta.
    """
    def _escribir(batch_df, batch_id):
        # Sin isEmpty() — lanzaría un job extra en executors que accede al
        # state store en HDFS y puede matar la query con UnknownHostException.
        try:
            filas = batch_df.toJSON().collect()
            if not filas:
                return

            ahora = datetime.now(_tz.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            errores_bulk = 0
            bulk_body = ""

            for fila in filas:
                doc = json.loads(fila)
                # @timestamp requerido por Grafana ES datasource (timeField: "@timestamp")
                doc["@timestamp"] = (
                    doc.get("ts_alerta")       # alertas: momento en que se generó la alerta
                    or doc.get("timestamp")    # cruces: timestamp del sensor
                    or ahora                   # fallback: momento de ingesta
                )
                bulk_body += json.dumps({"index": {"_index": indice}}) + "\n"
                bulk_body += json.dumps(doc) + "\n"

            req = _urllib_req.Request(
                f"{ES_HOST}/_bulk",
                data=bulk_body.encode("utf-8"),
                headers={"Content-Type": "application/x-ndjson"},
                method="POST",
            )
            with _urllib_req.urlopen(req, timeout=15) as resp:
                resp_body = json.loads(resp.read().decode("utf-8"))
                # /_bulk devuelve 200 aunque haya errores parciales: los comprobamos
                if resp_body.get("errors"):
                    errores_bulk = sum(
                        1 for item in resp_body.get("items", [])
                        if item.get("index", {}).get("error")
                    )
                    print(f"[ES WARN] batch={batch_id} índice={indice} "
                          f"docs={len(filas)} errores_parciales={errores_bulk}")
                else:
                    print(f"[ES OK] batch={batch_id} índice={indice} docs={len(filas)}")

        except Exception as e:
            print(f"[ES ERROR] batch={batch_id} índice={indice} {type(e).__name__}: {str(e)[:150]}")

    return _escribir


def escribir_en_hdfs(df, ruta: str, checkpoint: str):
    """
    Escribe un stream (errores o agregaciones) en HDFS como JSON.
    Cada batch se consolida en un único archivo con coalesce(1).
    """
    def _escribir_batch(batch_df, batch_id):
        # Sin isEmpty() — mismo motivo que escribir_en_es: lanzaría un job
        # en executors que accede al state store en HDFS pudiendo matar la query.
        # Si el batch está vacío, write.json() escribe 0 registros sin error.
        try:
            batch_df.coalesce(1).write.mode("append").json(ruta)
            print(f"[HDFS] batch={batch_id} destino={ruta}")
        except Exception as e:
            print(f"[HDFS ERROR] batch={batch_id} destino={ruta} — {type(e).__name__}: {str(e)[:150]}")

    return (
        df.writeStream
        .foreachBatch(_escribir_batch)
        .option("checkpointLocation", checkpoint)
        .outputMode("append")
        .trigger(processingTime="5 minutes")
    )


# ─────────────────────────────────────────────
# 12. UNIÓN DE STREAMS — REDUCCIÓN DE QUERIES
#
# 10 queries agrupadas por destino:
#
#  Query 1  → HDFS errores agua         (ruta distinta, no unificable)
#  Query 2  → HDFS errores eléctrico    (ruta distinta, no unificable)
#  Query 3  → ES alertas-sensores       (inmediatas)
#  Query 4  → ES alertas-sensores       (con watermark)
#  Query 5  → ES conocimiento-enriquecido (TODOS los cruces 1-6)
#  Query 6  → HDFS /procesado/sensores/trafico/
#  Query 7  → HDFS /procesado/sensores/electrico/
#  Query 8  → HDFS /procesado/sensores/agua/
#  Query 9  → HDFS /procesado/sensores/contaminacion/
#  Query 10 → HDFS /procesado/sensores/ruido/
# ─────────────────────────────────────────────

# ── Union de TODAS las alertas para ES ───────────────────────────────────
# Incluye: errores técnicos + alertas operativas + anomalías sostenidas
# ── Union de ALERTAS INMEDIATAS (sin watermark, sin ventana) ─────────────
# Estos streams emiten una fila por mensaje en cuanto pasa el filtro.
df_alertas_inmediatas = union_dfs([
    df_agua_errores,
    df_electrico_errores,
    df_alerta_ph,
    df_alerta_presion,
    df_alerta_fuga,
    df_alerta_ruido,
    df_alerta_tension,
    df_alerta_consumo,
])

# ── Union de ALERTAS CON VENTANA (con watermark) ─────────────────────────
# Estos streams tienen agregación temporal y emiten cuando la ventana cierra.
# Se separan de las inmediatas porque mezclar streams con y sin watermark en
# un union con append mode bloquea la emisión de los streams con watermark.
df_alertas_con_watermark = union_dfs([
    df_congestion_sostenida,
    df_pm25_sostenido,
])


# ── Union de TODOS los cruces de enriquecimiento para ES ─────────────────
df_todos_cruces = union_dfs([
    df_cruce1,
    df_cruce2,
    df_cruce3,
    df_cruce4,
    df_cruce5,
    df_cruce6,
])


# ─────────────────────────────────────────────
# 13. ARRANCAR TODAS LAS QUERIES
#
# Flujo completo de producción (ventanas de 1 hora, 10 min, 3 h):
#
#  Query 1  → HDFS /errores/agua/
#  Query 2  → HDFS /errores/electrico/
#  Query 3  → Elasticsearch: alertas-sensores (inmediatas)
#  Query 4  → Elasticsearch: alertas-sensores (con watermark)
#  Query 5  → Elasticsearch: conocimiento-enriquecido
#  Query 6  → HDFS /procesado/sensores/trafico/
#  Query 7  → HDFS /procesado/sensores/electrico/
#  Query 8  → HDFS /procesado/sensores/agua/
#  Query 9  → HDFS /procesado/sensores/contaminacion/
#  Query 10 → HDFS /procesado/sensores/ruido/
# ─────────────────────────────────────────────

queries = []

# Query 1 — Errores agua → HDFS /errores/agua/
queries.append(
    escribir_en_hdfs(
        df_agua_errores,
        f"{HDFS_ERRORES}/agua/",
        f"{HDFS_CHECKPOINTS}/errores_agua",
    ).start()
)

# Query 2 — Errores eléctrico → HDFS /errores/electrico/
queries.append(
    escribir_en_hdfs(
        df_electrico_errores,
        f"{HDFS_ERRORES}/electrico/",
        f"{HDFS_CHECKPOINTS}/errores_electrico",
    ).start()
)

# Query 3 — Alertas inmediatas → Elasticsearch: alertas-sensores
queries.append(
    df_alertas_inmediatas.writeStream
    .foreachBatch(escribir_en_es(ES_IDX_ALERTAS))
    .option("checkpointLocation", f"{HDFS_CHECKPOINTS}/alertas_inmediatas_es")
    .outputMode("append")
    .trigger(processingTime="20 seconds")
    .start()
)

# Query 4 — Alertas con ventana → Elasticsearch: alertas-sensores (mismo índice)
# Query separada de las inmediatas para que sus watermarks avancen sin
# bloquearse por las ramas sin watermark del otro union.
queries.append(
    df_alertas_con_watermark.writeStream
    .foreachBatch(escribir_en_es(ES_IDX_ALERTAS))
    .option("checkpointLocation", f"{HDFS_CHECKPOINTS}/alertas_watermark_es_v2")
    .outputMode("append")
    .trigger(processingTime="30 seconds")
    .start()
)

# Query 5 — TODOS los cruces → Elasticsearch: conocimiento-enriquecido
queries.append(
    df_todos_cruces.writeStream
    .foreachBatch(escribir_en_es(ES_IDX_ENRIQUECIDO))
    .option("checkpointLocation", f"{HDFS_CHECKPOINTS}/todos_cruces_es")
    .outputMode("append")
    .trigger(processingTime="20 seconds")
    .start()
)

# Queries 6-10 — Agregados (ventana 1 hora) → HDFS /procesado/sensores/
for df_hora, sensor in [
    (df_trafico_hora,       "trafico"),
    (df_electrico_hora,     "electrico"),
    (df_agua_hora,          "agua"),
    (df_contaminacion_hora, "contaminacion"),
    (df_ruido_hora,         "ruido"),
]:
    queries.append(
        escribir_en_hdfs(
            df_hora,
            f"{HDFS_SENSORES}/{sensor}/",
            f"{HDFS_CHECKPOINTS}/{sensor}_hora",
        ).start()
    )


# ─────────────────────────────────────────────
# 14. ESPERAR — MANTENER EL JOB ACTIVO
# ─────────────────────────────────────────────

print(f"[STREAMING] {len(queries)} queries activas. Pipeline: Validación → Alertas → Enriquecimiento (6 cruces) → Agregaciones. Ctrl+C para detener.")
spark.streams.awaitAnyTermination()