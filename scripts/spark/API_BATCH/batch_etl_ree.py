"""
ETL — API de Red Eléctrica de España (REE)
==========================================
Proyecto: UrbanIQ Analytics S.L. — Plataforma de Datos de Sevilla

Procesa dos endpoints independientes de REE con granularidades y propósitos distintos:

  Endpoint A — Precio de mercado (horario)
    Entrada : /raw/apis/ree/precio/*.json
    Salida  : /procesado/apis/ree/precio/           ← JOIN horario con sensor eléctrico
              /procesado/apis/ultima_hora/ree_precio/ ← contexto vigente para el streaming

  Endpoint B — Balance eléctrico (diario)
    Entrada : /raw/apis/ree/balance/*.json
    Salida  : /procesado/apis/ree/balance/           ← Proceso 3 (% renovable por día)

Transformación clave — hora_local estandarizada para JOIN:
  REE usa ISO 8601 con zona horaria explícita: "2026-04-14T08:00:00.000+02:00"
  → to_timestamp con patrón explícito → date_trunc("hour") en Europe/Madrid
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, explode, to_timestamp, date_trunc,
    lit, when
)


# ---------------------------------------------------------------------------
# Sesión Spark
# ---------------------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("ETL_REE")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------------------
# Rutas HDFS
# ---------------------------------------------------------------------------

HDFS_RAW_PRECIO   = "hdfs://namenode:9000/raw/apis/ree/precio/"
HDFS_RAW_BALANCE  = "hdfs://namenode:9000/raw/apis/ree/balance/"

HDFS_OUT_PRECIO       = "hdfs://namenode:9000/procesado/apis/ree/precio/"
HDFS_OUT_BALANCE      = "hdfs://namenode:9000/procesado/apis/ree/balance/"
HDFS_OUT_ULTIMA_HORA  = "hdfs://namenode:9000/procesado/apis/ultima_hora/ree_precio/"

# Patrón de fecha ISO con zona horaria que usa REE
# Ejemplo: "2026-04-14T08:00:00.000+02:00"
REE_TS_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"


# ===========================================================================
# ENDPOINT A — PRECIO DE MERCADO (horario)
# ===========================================================================
#
# Estructura del JSON:
#   included[]                          → un único elemento tipo "PVPC"
#     .attributes.values[]             → valor (€/MWh), percentage, datetime
#
# Solo se hace un explode sobre values[]; no hay anidamiento adicional.
# ===========================================================================

def etl_precio_mercado():
    """
    Lee los JSONs de precio de mercado de HDFS, aplana la estructura,
    limpia y genera hora_local. Escribe en /procesado/apis/ree/precio/
    y sobreescribe /procesado/apis/ultima_hora/ree_precio/ con el valor
    más reciente para que el streaming lo cargue en memoria.
    """

    print("[REE Precio] Leyendo datos crudos desde HDFS...")
    df_raw = spark.read.option("multiline", "true").json(HDFS_RAW_PRECIO)

    # ── 1. Aplanar estructura ──────────────────────────────────────────────
    # included[] tiene un único elemento PVPC; explotar values[]
    df_included = df_raw.select(
        explode(col("included")).alias("inc")
    )

    df_values = df_included.select(
        col("inc.type").alias("tipo_tarifa"),          # "PVPC"
        explode(col("inc.attributes.values")).alias("v")
    )

    df_flat = df_values.select(
        col("tipo_tarifa"),
        col("v.value").cast("double").alias("precio_mwh"),
        col("v.percentage").cast("double").alias("porcentaje"),
        col("v.datetime").alias("datetime_raw")
    )

    # ── 2. Timestamp normalizado ──────────────────────────────────────────
    # REE incluye zona horaria explícita; to_timestamp la respeta.
    # date_trunc garantiza que hora_local sea siempre el inicio de la hora.
    df_ts = df_flat.withColumn(
        "hora_local",
        date_trunc("hour", to_timestamp(col("datetime_raw"), REE_TS_PATTERN))
    )

    # ── 3. Limpieza ───────────────────────────────────────────────────────
    df_clean = (
        df_ts
        # Precio no puede ser nulo ni negativo
        .dropna(subset=["precio_mwh", "hora_local"])
        .filter(col("precio_mwh") >= 0)
        # Porcentaje en escala 0-1 (errores de escala dan valores > 1)
        .filter(col("porcentaje").between(0.0, 1.0))
        # Eliminar duplicados por hora (reintentos de ingesta)
        .dropDuplicates(["hora_local"])
        # Columnas finales ordenadas
        .select("hora_local", "precio_mwh", "porcentaje")
        .orderBy("hora_local")
    )

    print(f"[REE Precio] Registros limpios: {df_clean.count()}")
    df_clean.show(5, truncate=False)

    # ── 4. Escritura histórica ─────────────────────────────────────────────
    # Append para ir acumulando el histórico hora a hora
    (
        df_clean.write
        .mode("append")
        .json(HDFS_OUT_PRECIO)
    )
    print(f"[REE Precio] Guardado en {HDFS_OUT_PRECIO}")

    # ── 5. Última hora para streaming ──────────────────────────────────────
    # El streaming necesita el precio vigente en memoria. Se sobreescribe
    # con overwrite para que siempre haya un único fichero con el valor actual.
    df_ultima = df_clean.orderBy(col("hora_local").desc()).limit(1)
    (
        df_ultima.write
        .mode("overwrite")
        .json(HDFS_OUT_ULTIMA_HORA)
    )
    print(f"[REE Precio] Última hora guardada en {HDFS_OUT_ULTIMA_HORA}")


# ===========================================================================
# ENDPOINT B — BALANCE ELÉCTRICO (diario)
# ===========================================================================
#
# Estructura del JSON — 3 niveles de anidamiento:
#
#   included[]                          → tipo_grupo (Renovable, No-Renovable…)
#     .attributes.content[]            → tipo_fuente (Eólica, Nuclear, Solar…)
#       .attributes.values[]           → valor_mwh, porcentaje, datetime (diario)
#
# Se aplican tres explode() encadenados para llegar a los datos planos.
# Destino: Proceso 3 (cuántos días al mes la red operó con >70% renovable).
# ===========================================================================

def etl_balance_electrico():
    """
    Lee los JSONs de balance eléctrico de HDFS, aplana los tres niveles
    de anidamiento, limpia y genera hora_local a granularidad diaria.
    Escribe en /procesado/apis/ree/balance/.
    """

    print("[REE Balance] Leyendo datos crudos desde HDFS...")
    df_raw = spark.read.option("multiline", "true").json(HDFS_RAW_BALANCE)

    # ── 1. Primer explode — tipo_grupo (Renovable / No-Renovable…) ─────────
    df_grupo = df_raw.select(
        explode(col("included")).alias("grupo")
    ).select(
        col("grupo.type").alias("tipo_grupo"),         # "Renovable", "No-Renovable"…
        col("grupo.attributes.content").alias("content")
    )

    # ── 2. Segundo explode — tipo_fuente (Eólica, Solar, Nuclear…) ────────
    df_fuente = df_grupo.select(
        col("tipo_grupo"),
        explode(col("content")).alias("fuente")
    ).select(
        col("tipo_grupo"),
        col("fuente.type").alias("tipo_fuente"),       # "Eólica", "Nuclear"…
        col("fuente.groupId").alias("group_id"),
        col("fuente.attributes.values").alias("values")
    )

    # ── 3. Tercer explode — valores diarios (valor_mwh, porcentaje, fecha) ─
    df_values = df_fuente.select(
        col("tipo_grupo"),
        col("tipo_fuente"),
        col("group_id"),
        explode(col("values")).alias("v")
    ).select(
        col("tipo_grupo"),
        col("tipo_fuente"),
        col("group_id"),
        col("v.value").cast("double").alias("valor_mwh"),
        col("v.percentage").cast("double").alias("porcentaje"),
        col("v.datetime").alias("datetime_raw")
    )

    # ── 4. Timestamp normalizado ───────────────────────────────────────────
    # El balance es diario; date_trunc("day") garantiza consistencia aunque
    # REE publique la marca de medianoche con milisegundos.
    df_ts = df_values.withColumn(
        "hora_local",
        date_trunc("day", to_timestamp(col("datetime_raw"), REE_TS_PATTERN))
    )

    # ── 5. Limpieza ────────────────────────────────────────────────────────
    df_clean = (
        df_ts
        # Nulos en campos clave
        .dropna(subset=["valor_mwh", "hora_local"])
        # No puede haber energía negativa
        .filter(col("valor_mwh") >= 0)
        # Fechas bien formadas
        .filter(col("hora_local").isNotNull())
        # Porcentaje en escala 0-1
        .filter(col("porcentaje").between(0.0, 1.0))
        # Eliminar duplicados por día y fuente (reintentos de API)
        .dropDuplicates(["hora_local", "tipo_fuente"])
        # Columnas finales
        .select(
            "hora_local",
            "tipo_grupo",
            "tipo_fuente",
            "group_id",
            "valor_mwh",
            "porcentaje"
        )
        .orderBy("hora_local", "tipo_grupo", "tipo_fuente")
    )

    print(f"[REE Balance] Registros limpios: {df_clean.count()}")
    df_clean.show(10, truncate=False)

    # ── 6. Escritura ───────────────────────────────────────────────────────
    # Append para acumular el histórico de 30 días deslizantes.
    # El Proceso 3 leerá toda esta carpeta y calculará el % renovable diario.
    (
        df_clean.write
        .mode("append")
        .json(HDFS_OUT_BALANCE)
    )
    print(f"[REE Balance] Guardado en {HDFS_OUT_BALANCE}")


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    print("=" * 60)
    print("ETL REE — Precio de Mercado")
    print("=" * 60)
    etl_precio_mercado()

    print()
    print("=" * 60)
    print("ETL REE — Balance Eléctrico")
    print("=" * 60)
    etl_balance_electrico()

    spark.stop()
    print("ETL REE completado.")