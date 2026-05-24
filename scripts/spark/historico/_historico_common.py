#!/usr/bin/env python3
"""
Helpers comunes para los procesos batch historicos de UrbanIQ.
"""

from __future__ import annotations

import hashlib
import json
import os
import urllib.request as req
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession, functions as F

HDFS_BASE = os.environ.get("HDFS_BASE", "hdfs://namenode:9000")
ES_HOST = os.environ.get("ES_HOST", "http://elasticsearch:9200")

# Nota: Las constantes anteriores se pueden sobrescribir mediante
# variables de entorno en el contenedor/entorno de ejecución. Usar
# valores HDFS/ES adecuados para producción.


def build_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .getOrCreate()
    )
    # Nivel de logs reducido para evitar ruido en stdout durante ejecuciones
    # batch. Ajustar a DEBUG si necesita trazas para depuración local.
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_json(spark: SparkSession, path: str, recursive: bool = False):
    reader = spark.read.option("multiline", "false")
    if recursive:
        reader = reader.option("recursiveFileLookup", "true")
    return reader.json(path)

# read_json: lector JSON con opción de lectura recursiva. `multiline=false`
# permite leer ficheros JSONL (una línea = un JSON). Use `recursive=True`
# para leer carpetas con subcarpetas en HDFS.


def attach_grafana_timestamp(df: DataFrame, candidates: Sequence[str] = ("mes", "dia", "semana_inicio", "hora_local", "timestamp")) -> DataFrame:
    exprs = []
    for name in candidates:
        if name in df.columns:
            exprs.append(F.col(name).cast("timestamp"))
    if exprs:
        return df.withColumn("@timestamp", F.coalesce(*exprs))
    return df.withColumn("@timestamp", F.current_timestamp())

# attach_grafana_timestamp: añade la columna `@timestamp` usada por Grafana
# como campo temporal. Intenta usar columnas candidatas en orden y, si no
# existen, usa la hora actual como fallback.


def save_json(df: DataFrame, path: str) -> None:
    # Consolidamos en un único fichero por snapshot para facilitar la
    # inspección manual y consumo por procesos batch posteriores.
    # Atención: `coalesce(1)` no escala bien para datasets grandes.
    df.coalesce(1).write.mode("overwrite").json(path)


def _doc_id(doc: dict, id_fields: Sequence[str]) -> str:
    payload = {field: doc.get(field) for field in id_fields}
    raw = json.dumps(payload, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()

# _doc_id: genera un id determinista para Elasticsearch a partir de
# campos relevantes del documento. Esto evita duplicados y permite
# actualizaciones idempotentes si se indexa el mismo snapshot.


def index_to_es(df: DataFrame, index_name: str, id_fields: Sequence[str]) -> None:
    filas = df.toJSON().collect()
    if not filas:
        return

    bulk_body = []
    for fila in filas:
        doc = json.loads(fila)
        bulk_body.append(json.dumps({"index": {"_index": index_name, "_id": _doc_id(doc, id_fields)}}))
        bulk_body.append(json.dumps(doc, ensure_ascii=False, default=str))

    request = req.Request(
        f"{ES_HOST}/_bulk",
        data=("\n".join(bulk_body) + "\n").encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        method="POST",
    )
    with req.urlopen(request, timeout=20) as response:
        response.read()

# index_to_es: envía datos a Elasticsearch usando la API Bulk. Se genera
# un `_id` determinista para cada documento con `_doc_id` y se envía en
# formato NDJSON. `toJSON().collect()` recupera los JSON al driver —
# apropiado para volúmenes moderados (ej. snapshots históricos). Para
# grandes volúmenes, use conectores nativos o particione el envío.


def write_snapshot(df: DataFrame, hdfs_path: str, es_index: str, id_fields: Sequence[str]) -> DataFrame:
    enriched = attach_grafana_timestamp(df)
    save_json(enriched, hdfs_path)
    index_to_es(enriched, es_index, id_fields)
    return enriched

# write_snapshot: flujo común para procesos históricos:
# 1) añadir `@timestamp` compatible con Grafana
# 2) guardar snapshot en HDFS (JSON)
# 3) indexar en Elasticsearch (NDJSON bulk)
# Devuelve el DataFrame enriquecido para pasos posteriores si se necesitan.
