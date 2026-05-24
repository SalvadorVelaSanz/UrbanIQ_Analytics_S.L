"""
script_api_openmeteo.py
=======================
Ingesta de la API Open-Meteo (meteorología horaria para Sevilla).
Descarga la respuesta cruda de la API y la guarda tal cual en
data/raw/apis/openmeteo/.

Frecuencia de ejecución recomendada: cada hora.
Sin autenticación ni API key — completamente pública.
"""

# Comentarios inline añadidos: explica la detección de namenode, subida a HDFS,
# parámetros de consulta y formato de guardado local. Facilita la adaptación
# del script a entornos locales y su integración en pipelines.

import os
import json
import logging
import shutil
import subprocess
from pathlib import Path
import requests
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Configuración general de la ingesta
# ---------------------------------------------------------------------------

BASE_URL = "https://api.open-meteo.com/v1/forecast"
OUTPUT_DIR = os.path.join("data", "raw", "apis", "openmeteo")
HDFS_DIR = "/raw/apis/openmeteo"

# Coordenadas de Sevilla para fijar la consulta a la ciudad del proyecto
LAT = 37.3886
LON = -5.9823
TIMEZONE = "Europe/Madrid"

# Variables horarias que devolverá la API en formato horario
VARIABLES_HORARIAS = [
    "temperature_2m",
    "precipitation",
    "windspeed_10m",
    "winddirection_10m",
    "relativehumidity_2m",
    "weathercode",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [OpenMeteo] %(levelname)s — %(message)s",
)
log = logging.getLogger(__name__)


def get_namenode_container() -> str:
    """Devuelve el nombre del contenedor namenode activo."""
    # Si el contenedor viene definido por entorno, se usa directamente.
    container_name = os.environ.get("NAMENODE_CONTAINER", "").strip()
    if container_name:
        return container_name

    # Si no, se localiza entre los nombres habituales del entorno local.
    for candidate in ("namenode", "namenode_SVS"):
        result = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True,
            text=True,
            check=True,
        )
        active_names = {line.strip() for line in result.stdout.splitlines() if line.strip()}
        if candidate in active_names:
            return candidate

    raise RuntimeError("No se ha encontrado un contenedor namenode activo.")

# get_namenode_container: permite override por variable de entorno y busca
# los nombres más comunes si no se proporciona. Esto simplifica la ejecución
# en máquinas de desarrollo y en Docker Compose.


def subir_a_hdfs(local_file: str, hdfs_dir: str) -> None:
    """Copia un archivo local a HDFS dentro del contenedor namenode."""
    if shutil.which("docker") is None:
        raise RuntimeError("Docker no está disponible en el PATH.")

    # Primero se copia el fichero al contenedor, luego se inserta en HDFS.
    container_name = get_namenode_container()
    remote_path = f"/tmp/{Path(local_file).name}"

    subprocess.run(["docker", "cp", local_file, f"{container_name}:{remote_path}"], check=True)
    subprocess.run(
        ["docker", "exec", container_name, "hdfs", "dfs", "-mkdir", "-p", hdfs_dir],
        check=True,
    )
    subprocess.run(
        ["docker", "exec", container_name, "hdfs", "dfs", "-put", "-f", remote_path, hdfs_dir],
        check=True,
    )
    subprocess.run(["docker", "exec", container_name, "rm", "-f", remote_path], check=False)

# subir_a_hdfs: copia el archivo al contenedor y lo publica en HDFS. Se usa
# `/tmp` en el contenedor como zona temporal para evitar colisiones.

def fetch_openmeteo() -> dict:
    """Llama a la API y devuelve el JSON crudo."""
    # Se piden solo los campos que luego consumen los procesos batch.
    params = {
        "latitude":     LAT,
        "longitude":    LON,
        "hourly":       ",".join(VARIABLES_HORARIAS),
        "timezone":     TIMEZONE,
        "forecast_days": 1,
    }
    # Log de la petición para trazabilidad
    log.info("GET %s  params=%s", BASE_URL, params)

    # Ejecutar la petición HTTP con timeout; raise_for_status lanzará en 4xx/5xx
    resp = requests.get(BASE_URL, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


# Guardado local + HDFS

def guardar_json(datos: list[dict]) -> str:
    # Se guarda una copia local para trazabilidad y depuración.
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    ts = datetime.now(tz=timezone.utc).strftime("%Y%m%d_%H%M")
    filepath = os.path.join(OUTPUT_DIR, f"openmeteo_{ts}.json")
    total_registros = len(datos.get("hourly", {}).get("time", []))
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(datos, f, ensure_ascii=False, indent=2)
    subir_a_hdfs(filepath, HDFS_DIR)
    # Informar ruta y número de registros guardados para auditoría
    log.info("Guardado → %s  (%d registros)", filepath, total_registros)
    return filepath


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

def main():
    try:
        raw = fetch_openmeteo()
        guardar_json(raw)
        print("Ingesta Open-Meteo completada.")
    except requests.HTTPError as e:
        print(f"Error HTTP: {e}")
    except Exception as e:
        print(f"Error inesperado: {e}")


if __name__ == "__main__":
    main()
