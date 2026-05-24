"""
ETL — API de Open-Meteo (Meteorología Horaria)
===============================================
Proyecto: UrbanIQ Analytics S.L. — Plataforma de Datos de Sevilla

Procesa los datos meteorológicos horarios de Open-Meteo para Sevilla.

    Entrada : /raw/apis/openmeteo/*.json
    Salida  : /procesado/apis/openmeteo/              ← JOIN batch con sensores
              /procesado/apis/ultima_hora/openmeteo/  ← contexto vigente para el streaming

Open-Meteo usa formato COLUMNAR: arrays paralelos indexados por posición,
no una lista de registros. El ETL reconstruye las filas usando arrays_zip + explode.

Campos extraídos:
    temperature_2m       °C    — correlación consumo eléctrico / calor
    precipitation        mm    — correlación congestión tráfico
    windspeed_10m        km/h  — dispersión de contaminantes
    winddirection_10m    °     — dirección del viento (fuente de contaminación)
    relativehumidity_2m  %     — refinamiento consumo eléctrico por calor húmedo
    weathercode          WMO   — clasificación condición meteorológica

Transformación clave — hora_local estandarizada para JOIN:
    Open-Meteo entrega ISO sin zona pero ya en hora local Madrid:
    "2026-04-14T08:00" → to_timestamp directo → date_trunc("hour")
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, explode, arrays_zip, to_timestamp, date_trunc
)


# ---------------------------------------------------------------------------
# Sesión Spark
# ---------------------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("ETL_OpenMeteo")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------------------
# Rutas HDFS
# ---------------------------------------------------------------------------

HDFS_RAW         = "hdfs://namenode:9000/raw/apis/openmeteo/"
HDFS_OUT         = "hdfs://namenode:9000/procesado/apis/openmeteo/"
HDFS_ULTIMA_HORA = "hdfs://namenode:9000/procesado/apis/ultima_hora/openmeteo/"

# Códigos WMO reconocidos por el proyecto
# (cualquier código fuera de esta lista se descarta en limpieza)
WEATHERCODES_VALIDOS = [
    0, 1, 2, 3,
    45, 48,
    51, 53, 55,
    61, 63, 65,
    71, 73, 75, 77,
    80, 81, 82, 85, 86,
    95, 96, 99
]


# ===========================================================================
# ETL PRINCIPAL
# ===========================================================================

def etl_openmeteo():
    """
    Lee los JSONs de Open-Meteo de HDFS, reconstruye las filas a partir
    del formato columnar, limpia y genera hora_local.
    Escribe el histórico en /procesado/apis/openmeteo/ y el valor más
    reciente en /procesado/apis/ultima_hora/openmeteo/.
    """

    print("[OpenMeteo] Leyendo datos crudos desde HDFS...")
    df_raw = spark.read.option("multiline", "true").json(HDFS_RAW)

    # ── 1. Reconstrucción de filas desde formato columnar ──────────────────
    #
    # Open-Meteo devuelve los datos como arrays paralelos bajo hourly.*:
    #   hourly.time             → ["2026-05-03T00:00", "2026-05-03T01:00", …]
    #   hourly.temperature_2m   → [18.5, 17.9, …]
    #   … (todos con la misma longitud y alineados por índice)
    #
    # arrays_zip crea un array de structs alineados por posición.
    # Cada struct resultante tiene campos con el nombre del array de origen.
    # explode descompone ese array en una fila por hora.

    df_zipped = df_raw.withColumn(
        "rows",
        arrays_zip(
            col("hourly.time").alias("time"),
            col("hourly.temperature_2m").alias("temperature_2m"),
            col("hourly.precipitation").alias("precipitation"),
            col("hourly.windspeed_10m").alias("windspeed_10m"),
            col("hourly.winddirection_10m").alias("winddirection_10m"),
            col("hourly.relativehumidity_2m").alias("relativehumidity_2m"),
            col("hourly.weathercode").alias("weathercode")
        )
    )

    df_exploded = df_zipped.select(
        explode(col("rows")).alias("r")
    )

    # Extraer campos del struct con tipos explícitos
    df_flat = df_exploded.select(
        col("r.time").alias("time_str"),
        col("r.temperature_2m").cast("double").alias("temperature_2m"),
        col("r.precipitation").cast("double").alias("precipitation"),
        col("r.windspeed_10m").cast("double").alias("windspeed_10m"),
        col("r.winddirection_10m").cast("integer").alias("winddirection_10m"),
        col("r.relativehumidity_2m").cast("integer").alias("relativehumidity_2m"),
        col("r.weathercode").cast("integer").alias("weathercode")
    )

    # ── 2. Timestamp normalizado ───────────────────────────────────────────
    # Open-Meteo ya devuelve la hora en local Madrid (timezone=Europe/Madrid).
    # Formato: "2026-05-03T00:00" → pattern "yyyy-MM-dd'T'HH:mm"
    df_ts = df_flat.withColumn(
        "hora_local",
        date_trunc("hour", to_timestamp(col("time_str"), "yyyy-MM-dd'T'HH:mm"))
    )

    # ── 3. Limpieza ────────────────────────────────────────────────────────

    # 3a. Precipitación nula → 0 (sin lluvia, no es dato perdido)
    df_filled = df_ts.fillna({"precipitation": 0.0})

    df_clean = (
        df_filled
        # Temperatura físicamente imposible para Sevilla: -10 °C a 55 °C
        .filter(col("temperature_2m").between(-10, 55))
        # Velocidad del viento no puede ser negativa
        .filter(col("windspeed_10m") >= 0)
        # Dirección del viento: 0° a 360°
        .filter(col("winddirection_10m").between(0, 360))
        # Humedad relativa: 0% a 100%
        .filter(col("relativehumidity_2m").between(0, 100))
        # Weathercode debe ser un código WMO reconocido por el proyecto
        .filter(col("weathercode").isin(WEATHERCODES_VALIDOS))
        # Eliminar duplicados por hora (reintentos de ingesta)
        .dropDuplicates(["hora_local"])
        # Columnas finales
        .select(
            "hora_local",
            "temperature_2m",
            "precipitation",
            "windspeed_10m",
            "winddirection_10m",
            "relativehumidity_2m",
            "weathercode"
        )
        .orderBy("hora_local")
    )

    print(f"[OpenMeteo] Registros limpios: {df_clean.count()}")
    df_clean.show(5, truncate=False)

    # ── 4. Escritura histórica ─────────────────────────────────────────────
    # JOIN batch con los sensores de tráfico, eléctrico, contaminación y ruido.
    (
        df_clean.write
        .mode("append")
        .json(HDFS_OUT)
    )
    print(f"[OpenMeteo] Guardado en {HDFS_OUT}")

    # ── 5. Última hora para streaming ──────────────────────────────────────
    # Los cruces 1, 2, 4, 5 y 6 del streaming cargan este valor en memoria
    # para enriquecer los mensajes de sensor en tiempo real.
    df_ultima = df_clean.orderBy(col("hora_local").desc()).limit(1)
    (
        df_ultima.write
        .mode("overwrite")
        .json(HDFS_ULTIMA_HORA)
    )
    print(f"[OpenMeteo] Última hora guardada en {HDFS_ULTIMA_HORA}")


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    print("=" * 60)
    print("ETL Open-Meteo — Meteorología Horaria")
    print("=" * 60)
    etl_openmeteo()
    spark.stop()
    print("ETL Open-Meteo completado.")