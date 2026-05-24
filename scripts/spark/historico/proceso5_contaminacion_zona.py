#!/usr/bin/env python3
"""
Proceso 5 batch historico.
Promedio mensual de PM2.5 y NO2 por zona.
"""

from pathlib import Path
from pyspark.sql import functions as F

# Import helper desde la misma carpeta `historico`
BASE_DIR = Path(__file__).resolve().parent
import sys
if str(BASE_DIR) not in sys.path:
    sys.path.append(str(BASE_DIR))

from _historico_common import HDFS_BASE, build_spark, read_json, write_snapshot

ES_INDEX = "historico-proceso-05-contaminacion-zona"
HDFS_OUT = f"{HDFS_BASE}/resultados/proceso5_contaminacion_zona/"


def main() -> None:
    spark = build_spark("UrbanIQ-Historico-Proceso5")
    # Leemos los datos de contaminacion procesados por el pipeline de streaming
    # (agregados por hora). `read_json` manejará JSONL y ficheros en HDFS.
    df = read_json(spark, f"{HDFS_BASE}/procesado/sensores/contaminacion/")

    resultado = (
        # Agrupamos por mes y zona para obtener series mensuales de calidad
        # del aire: medias de PM2.5/NO2 y máximo de CO. `count` aporta
        # número de muestras para valorar robustez estadística.
        df.filter(F.col("hora_local").isNotNull())
        .withColumn("mes", F.date_trunc("month", F.col("hora_local")))
        .groupBy("mes", "zona")
        .agg(
            F.avg(F.col("pm2_5_medio")).alias("pm2_5_medio"),
            F.avg(F.col("no2_medio")).alias("no2_medio"),
            F.max(F.col("co_max")).alias("co_max"),
            F.count("*").alias("muestras"),
        )
        .withColumn("proceso", F.lit("proceso5_contaminacion_zona"))
        .orderBy("mes", "zona")
    )

    write_snapshot(resultado, HDFS_OUT, ES_INDEX, ["proceso", "zona", "mes"])
    spark.stop()


if __name__ == "__main__":
    main()
