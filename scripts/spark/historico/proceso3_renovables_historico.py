#!/usr/bin/env python3
"""
Proceso 3 batch historico.
Dias del mes con mas del 70% de energia renovable.
"""

from pathlib import Path
from pyspark.sql import functions as F

# Import helper desde la misma carpeta `historico`
BASE_DIR = Path(__file__).resolve().parent
import sys
if str(BASE_DIR) not in sys.path:
    sys.path.append(str(BASE_DIR))

from _historico_common import HDFS_BASE, build_spark, read_json, write_snapshot

ES_INDEX = "historico-proceso-03-renovables-historico"
HDFS_OUT = f"{HDFS_BASE}/resultados/proceso3_renovables_historico/"


def main() -> None:
    spark = build_spark("UrbanIQ-Historico-Proceso3")
    # Leemos el endpoint de balance eléctrico de REE ya almacenado en HDFS.
    df = read_json(spark, f"{HDFS_BASE}/procesado/apis/ree/balance/")

    diario = (
        # Calculamos energía renovable total por día y la fracción sobre
        # la demanda total (considerando sólo grupos de generación).
        df.filter(F.col("hora_local").isNotNull())
        .withColumn("dia", F.date_trunc("day", F.col("hora_local")))
        .groupBy("dia")
        .agg(
            F.sum(F.when(F.col("tipo_grupo") == "Renovable", F.col("valor_mwh")).otherwise(F.lit(0.0))).alias("mwh_renovable"),
            # El endpoint contiene filas no relacionadas con generación; filtramos
            # para calcular correctamente el denominador de la fracción renovable.
            F.sum(F.when(F.col("tipo_grupo").isin("Renovable", "No-Renovable"), F.col("valor_mwh")).otherwise(F.lit(0.0))).alias("demanda_total_mwh"),
        )
        .withColumn(
            "porcentaje_renovable",
            F.when(F.col("demanda_total_mwh") > 0, F.col("mwh_renovable") / F.col("demanda_total_mwh")).otherwise(F.lit(None))
        )
    )

    resultado = (
        diario.withColumn("mes", F.date_trunc("month", F.col("dia")))
        .groupBy("mes")
        .agg(
            F.sum(F.when(F.col("porcentaje_renovable") > 0.70, F.lit(1)).otherwise(F.lit(0))).cast("int").alias("dias_renovables_gt70"),
            F.avg(F.col("porcentaje_renovable")).alias("porcentaje_medio_renovable"),
            F.sum(F.col("demanda_total_mwh")).alias("demanda_total_mwh"),
            F.count("*").alias("dias_analizados"),
        )
        .withColumn("proceso", F.lit("proceso3_renovables_historico"))
        .orderBy("mes")
    )

    write_snapshot(resultado, HDFS_OUT, ES_INDEX, ["proceso", "mes"])
    spark.stop()


if __name__ == "__main__":
    main()