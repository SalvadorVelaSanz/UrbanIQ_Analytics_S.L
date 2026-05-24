#!/usr/bin/env python3
"""
Proceso 2 batch historico.
Ranking de zonas mas congestionadas por franja horaria.
"""

from pathlib import Path
from pyspark.sql import Window, functions as F

# Import helper desde la misma carpeta `historico`
BASE_DIR = Path(__file__).resolve().parent
import sys
if str(BASE_DIR) not in sys.path:
    sys.path.append(str(BASE_DIR))

from _historico_common import HDFS_BASE, build_spark, read_json, write_snapshot

ES_INDEX = "historico-proceso-02-ranking-trafico"
HDFS_OUT = f"{HDFS_BASE}/resultados/proceso2_ranking_trafico/"


def main() -> None:
    spark = build_spark("UrbanIQ-Historico-Proceso2")
    # Leemos las agregaciones horarias de tráfico generadas por el streaming
    df = read_json(spark, f"{HDFS_BASE}/procesado/sensores/trafico/")

    base = (
        # Agrupamos por semana_inicio y franja horaria (p.ej. "08:00") para
        # obtener un ranking semanal por franja de las zonas más congestionadas.
        df.filter(F.col("hora_local").isNotNull())
        .withColumn("semana_inicio", F.date_trunc("week", F.col("hora_local")))
        .withColumn("franja_horaria", F.concat(F.lpad(F.hour("hora_local").cast("string"), 2, "0"), F.lit(":00")))
        .groupBy("semana_inicio", "franja_horaria", "zona")
        .agg(
            F.avg(F.col("congestion_media_hora")).alias("congestion_media"),
            F.avg(F.col("velocidad_media_hora")).alias("velocidad_media"),
            F.sum(F.col("vehiculos_hora")).alias("vehiculos_franja_semana"),
            F.count("*").alias("muestras"),
        )
    )

    ventana = Window.partitionBy("semana_inicio", "franja_horaria").orderBy(F.col("congestion_media").desc(), F.col("velocidad_media").asc())

    resultado = (
        # Calculamos `puesto` con dense_rank() por partición (semana/franja)
        # y filtramos top-10. `dense_rank` evita huecos en la numeración.
        base.withColumn("puesto", F.dense_rank().over(ventana))
        .filter(F.col("puesto") <= 10)
        .withColumn("proceso", F.lit("proceso2_ranking_trafico"))
        .orderBy("semana_inicio", "franja_horaria", "puesto", "zona")
    )

    write_snapshot(resultado, HDFS_OUT, ES_INDEX, ["proceso", "semana_inicio", "franja_horaria", "zona"])
    spark.stop()


if __name__ == "__main__":
    main()