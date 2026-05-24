#!/usr/bin/env python3
"""
Proceso 1 batch historico.
Consumo electrico total por zona y mes.
"""

from pathlib import Path
from pyspark.sql import functions as F

# Import helper desde la misma carpeta `historico`
BASE_DIR = Path(__file__).resolve().parent
import sys
if str(BASE_DIR) not in sys.path:
    sys.path.append(str(BASE_DIR))

from _historico_common import HDFS_BASE, build_spark, read_json, write_snapshot

ES_INDEX = "historico-proceso-01-consumo-zona-mes"
HDFS_OUT = f"{HDFS_BASE}/resultados/proceso1_consumo_zona_mes/"


def main() -> None:
    spark = build_spark("UrbanIQ-Historico-Proceso1")
    # Leemos las agregaciones por hora del sensor electrico.
    df = read_json(spark, f"{HDFS_BASE}/procesado/sensores/electrico/")

    resultado = (
        # Agregación mensual por zona: sumamos consumo medio por hora para
        # aproximar consumo total kWh en el mes. `muestras` indica cuántas
        # horas se han contabilizado para esa zona/mes.
        df.filter(F.col("hora_local").isNotNull())
        .withColumn("mes", F.date_trunc("month", F.col("hora_local")))
        .groupBy("mes", "zona")
        .agg(
            F.sum(F.col("consumo_medio_kw")).alias("consumo_total_kwh"),
            F.avg(F.col("consumo_medio_kw")).alias("consumo_medio_kw"),
            F.max(F.col("consumo_max_kw")).alias("consumo_max_kw"),
            F.count("*").alias("muestras"),
        )
        .withColumn("proceso", F.lit("proceso1_consumo_zona_mes"))
        .orderBy("mes", "zona")
    )

    write_snapshot(resultado, HDFS_OUT, ES_INDEX, ["proceso", "zona", "mes"])
    spark.stop()


if __name__ == "__main__":
    main()
