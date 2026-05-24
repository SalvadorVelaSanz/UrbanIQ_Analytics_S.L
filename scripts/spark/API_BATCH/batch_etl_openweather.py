"""
ETL — API de OpenWeather Air Quality (Calidad del Aire)
=======================================================
Proyecto: UrbanIQ Analytics S.L. — Plataforma de Datos de Sevilla

Procesa el histórico horario de calidad del aire de OpenWeather
(endpoint /air_pollution/history) para las coordenadas de Sevilla.

    Entrada : /raw/apis/openweather/*.json
    Salida  : /procesado/apis/openweather/              ← JOIN batch con sensor contaminación
              /procesado/apis/ultima_hora/openweather/  ← contexto vigente para el streaming

Campos extraídos (todos en µg/m³, igual que el sensor de contaminación):
    aqi      —  Índice de calidad del aire (1=Buena … 5=Muy mala)
    co       —  Monóxido de carbono
    no       —  Óxido nítrico
    no2      —  Dióxido de nitrógeno   ← comparado con sensor en JOIN de validación
    o3       —  Ozono
    so2      —  Dióxido de azufre
    pm2_5    —  Partículas finas        ← comparado con sensor en JOIN de validación
    pm10     —  Partículas gruesas
    nh3      —  Amoniaco

Transformación clave — hora_local estandarizada para JOIN:
    OpenWeather entrega Unix timestamps en UTC:
    dt (int, segundos) → from_unixtime → from_utc_timestamp(…, "Europe/Madrid")
                       → date_trunc("hour")

    PM2.5 y NO2 son los únicos campos que el ETL del sensor agrega en ventana
    horaria (pm2_5_medio, no2_medio), por lo que el JOIN de validación batch
    y el Cruce 5 del streaming usan exclusivamente esos dos campos para
    comparar sensor vs OpenWeather y detectar posibles fallos del dispositivo.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, explode, from_unixtime, from_utc_timestamp, date_trunc
)


# ---------------------------------------------------------------------------
# Sesión Spark
# ---------------------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("ETL_OpenWeather")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------------------
# Rutas HDFS
# ---------------------------------------------------------------------------

HDFS_RAW         = "hdfs://namenode:9000/raw/apis/openweather/"
HDFS_OUT         = "hdfs://namenode:9000/procesado/apis/openweather/"
HDFS_ULTIMA_HORA = "hdfs://namenode:9000/procesado/apis/ultima_hora/openweather/"


# ===========================================================================
# ETL PRINCIPAL
# ===========================================================================

def etl_openweather():
    """
    Lee los JSONs del endpoint /air_pollution/history de HDFS, aplana
    la lista de registros horarios, convierte el timestamp Unix UTC a
    hora local Madrid y aplica las limpiezas especificadas en el proyecto.
    Escribe el histórico y el contexto vigente para el streaming.
    """

    print("[OpenWeather] Leyendo datos crudos desde HDFS...")
    df_raw = spark.read.option("multiline", "true").json(HDFS_RAW)

    # ── 1. Aplanar la lista de registros horarios ──────────────────────────
    #
    # Estructura del JSON:
    #   {
    #     "coord": {...},
    #     "list": [
    #       {
    #         "main":       { "aqi": 3 },
    #         "components": { "co": 107.78, "no": 0, "no2": 3.67,
    #                         "o3": 99.29, "so2": 2.88,
    #                         "pm2_5": 2.33, "pm10": 5.91, "nh3": 0.1 },
    #         "dt": 1777680000     ← Unix timestamp UTC en segundos
    #       },
    #       ...
    #     ]
    #   }
    #
    # Un único explode sobre list[] descompone el array en filas individuales.

    df_lista = df_raw.select(
        explode(col("list")).alias("entry")
    )

    df_flat = df_lista.select(
        col("entry.main.aqi").cast("integer").alias("aqi"),
        col("entry.components.co").cast("double").alias("co"),
        col("entry.components.no").cast("double").alias("no"),
        col("entry.components.no2").cast("double").alias("no2"),
        col("entry.components.o3").cast("double").alias("o3"),
        col("entry.components.so2").cast("double").alias("so2"),
        col("entry.components.pm2_5").cast("double").alias("pm2_5"),
        col("entry.components.pm10").cast("double").alias("pm10"),
        col("entry.components.nh3").cast("double").alias("nh3"),
        col("entry.dt").cast("long").alias("dt")
    )

    # ── 2. Conversión de timestamp UTC → hora local Madrid ─────────────────
    #
    # Pasos según el proyecto (sección 5.3):
    #   1. from_unixtime(dt)              → timestamp naive en UTC como string
    #   2. from_utc_timestamp(…, "Europe/Madrid") → timestamp en hora local
    #   3. date_trunc("hour", …)          → truncado al inicio de la hora
    #
    # Esta secuencia es necesaria porque OpenWeather entrega Unix UTC mientras
    # que todos los JOINs del sistema se hacen sobre hora_local en Madrid.

    df_ts = df_flat.withColumn(
        "hora_local",
        date_trunc(
            "hour",
            from_utc_timestamp(
                from_unixtime(col("dt")).cast("timestamp"),
                "Europe/Madrid"
            )
        )
    )

    # ── 3. Limpieza ────────────────────────────────────────────────────────

    df_clean = (
        df_ts
        # Eliminar registros con timestamp fuera del rango esperado (dt = 0 o nulo)
        .filter(col("hora_local").isNotNull())
        # AQI válido: escala de 1 (Buena) a 5 (Muy mala)
        .filter(col("aqi").between(1, 5))
        # Ningún componente puede tener concentración negativa
        .filter(col("pm2_5") >= 0)
        .filter(col("pm10") >= 0)
        .filter(col("no2") >= 0)
        .filter(col("co") >= 0)
        .filter(col("o3") >= 0)
        .filter(col("so2") >= 0)
        .filter(col("no") >= 0)
        .filter(col("nh3") >= 0)
        # Eliminar duplicados por hora (reintentos de ingesta)
        .dropDuplicates(["hora_local"])
        # Columnas finales — dt ya no se necesita; hora_local es el identificador
        .select(
            "hora_local",
            "aqi",
            "pm2_5",
            "pm10",
            "no2",
            "no",
            "co",
            "o3",
            "so2",
            "nh3"
        )
        .orderBy("hora_local")
    )

    print(f"[OpenWeather] Registros limpios: {df_clean.count()}")
    df_clean.show(5, truncate=False)

    # ── 4. Escritura histórica ─────────────────────────────────────────────
    # JOIN batch de validación con el sensor de contaminación:
    # pm2_5_medio y no2_medio del sensor se comparan con pm2_5 y no2
    # de OpenWeather para detectar discrepancias absolutas > 15 µg/m³
    # (posible sensor defectuoso).
    (
        df_clean.write
        .mode("append")
        .json(HDFS_OUT)
    )
    print(f"[OpenWeather] Guardado en {HDFS_OUT}")

    # ── 5. Última hora para streaming ──────────────────────────────────────
    # El Cruce 5 del streaming carga este valor en memoria para comparar
    # en tiempo real los valores del sensor con los de OpenWeather y
    # clasificar discrepancias como posible fallo o evento local real.
    df_ultima = df_clean.orderBy(col("hora_local").desc()).limit(1)
    (
        df_ultima.write
        .mode("overwrite")
        .json(HDFS_ULTIMA_HORA)
    )
    print(f"[OpenWeather] Última hora guardada en {HDFS_ULTIMA_HORA}")


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    print("=" * 60)
    print("ETL OpenWeather — Calidad del Aire (Histórico Horario)")
    print("=" * 60)
    etl_openweather()
    spark.stop()
    print("ETL OpenWeather completado.")