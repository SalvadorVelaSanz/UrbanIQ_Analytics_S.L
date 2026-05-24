#!/usr/bin/env python3
"""
Proceso 6 batch historico.
Correlacion lluvia-trafico por zona y mes.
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

ES_INDEX = "historico-proceso-06-correlacion-lluvia-trafico"
HDFS_JOIN = f"{HDFS_BASE}/procesado/cruzado/trafico_clima/"
HDFS_OUT = f"{HDFS_BASE}/resultados/proceso6_correlacion_lluvia_trafico/"


def main() -> None:
    spark = build_spark("UrbanIQ-Historico-Proceso6")
    # Leemos los snapshots almacenados en HDFS por los pipelines streaming/batch
    # `read_json` soporta JSONL y lectura recursiva si es necesario.
    trafico = read_json(spark, f"{HDFS_BASE}/procesado/sensores/trafico/")
    meteo = read_json(spark, f"{HDFS_BASE}/procesado/apis/openmeteo/")

    trafico_base = (
        # Normalizamos el dataset de tráfico: sólo filas con `hora_local` válidas
        # y las columnas relevantes para el análisis. `dropDuplicates` evita
        # duplicados en la misma hora/zona producidos por snapshots anteriores.
        trafico.filter(F.col("hora_local").isNotNull())
        .select("hora_local", "zona", "congestion_media_hora", "velocidad_media_hora", "vehiculos_hora")
        .dropDuplicates(["hora_local", "zona"])
    )

    meteo_base = (
        # Dataset meteorológico: nos interesa la precipitación por hora.
        # `dropDuplicates` protege contra múltiples archivos con la misma hora.
        meteo.filter(F.col("hora_local").isNotNull())
        .select("hora_local", "precipitation", "weathercode")
        .dropDuplicates(["hora_local"])
    )

    cruce = (
        # JOIN entre tráfico y meteorología.
        # Usamos `broadcast(meteo_base)` porque la tabla meteo suele ser
        # mucho más pequeña que los agregados horarios de tráfico; esto
        # fuerza un broadcast join y evita un shuffle costoso.
        trafico_base.join(F.broadcast(meteo_base), on="hora_local", how="left")
        # `lluvia_bool` es 1 si hubo precipitación > 0. Usamos int para
        # poder aplicar correlación y conteos fácilmente.
        .withColumn("lluvia_bool", (F.col("precipitation") > 0).cast("int"))
        # `mes` se calcula truncando la fecha a mes — sirve para agrupar
        # por periodos mensuales en el análisis de correlación.
        .withColumn("mes", F.date_trunc("month", F.col("hora_local")))
        .withColumn("proceso", F.lit("proceso6_correlacion_lluvia_trafico"))
    )

    # Guardamos el JOIN en HDFS para trazabilidad y depuración. Ordenado por
    # hora/zona facilita la inspección manual y comparaciones posteriores.
    save_json(cruce.orderBy("hora_local", "zona"), HDFS_JOIN)

    resultado = (
        cruce.groupBy("mes", "zona")
        .agg(
            F.corr(F.col("lluvia_bool").cast("double"), F.col("congestion_media_hora")).alias("correlacion_lluvia_congestion"),
            # Correlación Pearson entre lluvia (0/1) y congestión media.
            # Cast a double porque `corr` requiere tipos numéricos.
            F.avg(F.when(F.col("lluvia_bool") == 1, F.col("congestion_media_hora"))).alias("congestion_media_lluvia"),
            F.avg(F.when(F.col("lluvia_bool") == 0, F.col("congestion_media_hora"))).alias("congestion_media_seca"),
            # Conteos de muestras por condición para validar la robustez
            # estadística de cada agrupación (mes/zona).
            F.sum(F.when(F.col("lluvia_bool") == 1, F.lit(1)).otherwise(F.lit(0))).cast("int").alias("muestras_lluvia"),
            F.sum(F.when(F.col("lluvia_bool") == 0, F.lit(1)).otherwise(F.lit(0))).cast("int").alias("muestras_seca"),
        )
        .withColumn("delta_congestion", F.col("congestion_media_lluvia") - F.col("congestion_media_seca"))
        .withColumn("proceso", F.lit("proceso6_correlacion_lluvia_trafico"))
        .orderBy("mes", "zona")
    )

    write_snapshot(resultado, HDFS_OUT, ES_INDEX, ["proceso", "zona", "mes"])
    spark.stop()


if __name__ == "__main__":
    main()
