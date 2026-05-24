#!/usr/bin/env python3
"""
Proceso 4 batch historico.
Conteo de anomalias tecnicas por sensor y dia.
"""

from pathlib import Path
from pyspark.sql import functions as F

# Import helper desde la misma carpeta `historico`
BASE_DIR = Path(__file__).resolve().parent
import sys
if str(BASE_DIR) not in sys.path:
    sys.path.append(str(BASE_DIR))

from _historico_common import HDFS_BASE, build_spark, read_json, write_snapshot

ES_INDEX = "historico-proceso-04-anomalias-sensores"
HDFS_OUT = f"{HDFS_BASE}/resultados/proceso4_anomalias_sensores/"


def main() -> None:
    spark = build_spark("UrbanIQ-Historico-Proceso4")
    # Leemos todos los errores técnicos almacenados en HDFS. `recursive=True`
    # permite recoger errores en subcarpetas si existen.
    df = read_json(spark, f"{HDFS_BASE}/errores/", recursive=True)

    base = (
        # Normalizamos la hora del error priorizando `ts_alerta` (momento de
        # generación de la alerta) y, si falta, usamos el timestamp del sensor.
        df.withColumn("momento_error", F.coalesce(F.col("ts_alerta"), F.col("timestamp")))
        .filter(F.col("momento_error").isNotNull())
        .withColumn("dia", F.date_trunc("day", F.col("momento_error")))
        # Normalizamos la categoría del error: preferimos la etiqueta más
        # específica (`tipo_alerta`) si está presente; fallback a `tipo_error`.
        .withColumn("tipo_error_normalizado", F.coalesce(F.col("tipo_alerta"), F.col("tipo_error"), F.lit("error_desconocido")))
        .withColumn("zona_normalizada", F.coalesce(F.col("zona"), F.lit("desconocida")))
    )

    resultado = (
        # Contamos anomalias por día, sensor, tipo y zona. Renombramos las
        # columnas normalizadas para producir la salida final esperada.
        base.groupBy("dia", "id_sensor", "tipo_error_normalizado", "zona_normalizada")
        .agg(F.count("*").alias("anomalias_dia"))
        .withColumnRenamed("tipo_error_normalizado", "tipo_error")
        .withColumnRenamed("zona_normalizada", "zona")
        .withColumn("proceso", F.lit("proceso4_anomalias_sensores"))
        .orderBy("dia", "id_sensor", "tipo_error")
    )

    write_snapshot(resultado, HDFS_OUT, ES_INDEX, ["proceso", "dia", "id_sensor", "tipo_error", "zona"])
    spark.stop()


if __name__ == "__main__":
    main()