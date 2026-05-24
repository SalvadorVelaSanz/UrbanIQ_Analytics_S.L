#!/usr/bin/env python3
"""
Proceso 7 batch historico.
Correlacion temperatura nocturna-ruido por zona y mes.
Tambien deja el JOIN batch en HDFS para trazabilidad.
"""

from pathlib import Path
from pyspark.sql import functions as F

# Import helper desde la misma carpeta `historico`
BASE_DIR = Path(__file__).resolve().parent
import sys
if str(BASE_DIR) not in sys.path:
    sys.path.append(str(BASE_DIR))

from _historico_common import HDFS_BASE, build_spark, read_json, save_json, write_snapshot

ES_INDEX = "historico-proceso-07-correlacion-calor-ruido"
HDFS_JOIN = f"{HDFS_BASE}/procesado/cruzado/ruido_clima/"
HDFS_OUT = f"{HDFS_BASE}/resultados/proceso7_correlacion_calor_ruido/"


def main() -> None:
    spark = build_spark("UrbanIQ-Historico-Proceso7")
    # Leemos datos de ruido y la API de Open-Meteo desde HDFS.
    ruido = read_json(spark, f"{HDFS_BASE}/procesado/sensores/ruido/")
    meteo = read_json(spark, f"{HDFS_BASE}/procesado/apis/openmeteo/")

    ruido_base = (
        # Filtramos solo horas nocturnas (23:00-06:59) porque el análisis
        # busca correlación temperatura nocturna vs ruido. `dropDuplicates`
        # evita múltiples registros para la misma hora/zona.
        ruido.filter(F.col("hora_local").isNotNull())
        .select("hora_local", "zona", "leq_1h_db")
        .dropDuplicates(["hora_local", "zona"])
        .filter((F.hour("hora_local") >= 23) | (F.hour("hora_local") < 7))
    )

    meteo_base = (
        # Tabla meteorológica con temperatura a 2m por hora.
        meteo.filter(F.col("hora_local").isNotNull())
        .select("hora_local", "temperature_2m")
        .dropDuplicates(["hora_local"])
    )

    cruce = (
        # JOIN ruido <> meteo por hora. Broadcast porque `meteo_base` es
        # pequeña comparada con los agregados de ruido.
        ruido_base.join(F.broadcast(meteo_base), on="hora_local", how="left")
        .withColumn("mes", F.date_trunc("month", F.col("hora_local")))
        .withColumn("proceso", F.lit("proceso7_correlacion_calor_ruido"))
    )

    save_json(cruce.orderBy("hora_local", "zona"), HDFS_JOIN)

    resultado = (
        cruce.groupBy("mes", "zona")
        .agg(
            F.corr(F.col("temperature_2m"), F.col("leq_1h_db")).alias("correlacion_temp_ruido"),
            # Correlación Pearson entre temperatura y nivel sonoro.
            F.avg(F.when(F.col("temperature_2m") > 25, F.col("leq_1h_db"))).alias("leq_media_noche_calida"),
            F.avg(F.when(F.col("temperature_2m") <= 25, F.col("leq_1h_db"))).alias("leq_media_noche_fria"),
            F.count("*").alias("muestras"),
        )
        .withColumn("delta_leq", F.col("leq_media_noche_calida") - F.col("leq_media_noche_fria"))
        .withColumn("proceso", F.lit("proceso7_correlacion_calor_ruido"))
        .orderBy("mes", "zona")
    )

    write_snapshot(resultado, HDFS_OUT, ES_INDEX, ["proceso", "zona", "mes"])
    spark.stop()


if __name__ == "__main__":
    main()
