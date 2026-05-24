"""
script_api_openweather.py
=========================
Ingesta de la API OpenWeather — Air Pollution (calidad del aire).
Descarga la respuesta cruda y la guarda tal cual en
data/raw/apis/openweather/.

Frecuencia de ejecución recomendada: cada hora.
Autenticación: API Key como parámetro `appid`.
"""

# Comentarios inline añadidos: este script explica pasos de carga de .env,
# detección del contenedor namenode, subida a HDFS y guardado local.
# Sirve como guía para adaptarlo a entornos locales o automatizados.

import os
import json
import logging
import shutil
import subprocess
from pathlib import Path
import requests
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# Configuración general de la ingesta
# ---------------------------------------------------------------------------

BASE_URL = "https://api.openweathermap.org/data/2.5"
OUTPUT_DIR = os.path.join("data", "raw", "apis", "openweather")
HDFS_DIR = "/raw/apis/openweather"


def cargar_variables_entorno_local() -> None:
    """Carga variables desde un .env local si existe en la raíz del proyecto."""
    raiz_proyecto = Path(__file__).resolve().parents[2]
    archivo_env = raiz_proyecto / ".env"

    if not archivo_env.exists():
        return

    # Se evita sobrescribir variables ya definidas fuera del archivo.
    with archivo_env.open("r", encoding="utf-8") as f:
        for linea in f:
            linea = linea.strip()
            if not linea or linea.startswith("#") or "=" not in linea:
                continue

            clave, valor = linea.split("=", 1)
            clave = clave.strip()
            valor = valor.strip().strip('"').strip("'")
            os.environ.setdefault(clave, valor)


cargar_variables_entorno_local()
API_KEY = os.environ.get("OPENWEATHER_API_KEY", "").strip()

if not API_KEY:
    raise RuntimeError(
        "Falta OPENWEATHER_API_KEY. Define la variable de entorno o añádela al archivo .env."
    )

# Coordenadas de Sevilla para acotar la consulta al ámbito del proyecto
LAT = 37.3886
LON = -5.9823

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [OpenWeather] %(levelname)s — %(message)s",
)
log = logging.getLogger(__name__)


def get_namenode_container() -> str:
    """Devuelve el nombre del contenedor namenode activo."""
    # Se respeta primero la variable de entorno si el usuario ya la fijó.
    container_name = os.environ.get("NAMENODE_CONTAINER", "").strip()
    if container_name:
        return container_name

    # Si no existe, se buscan los nombres más habituales del entorno Docker.
    result = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
        check=True,
    )
    active_names = {line.strip() for line in result.stdout.splitlines() if line.strip()}
    for candidate in ("namenode", "namenode_SVS"):
        if candidate in active_names:
            return candidate

    raise RuntimeError("No se ha encontrado un contenedor namenode activo.")

# get_namenode_container: devuelve un nombre de contenedor útil para
# operaciones docker-based; permite override con NAMENODE_CONTAINER.


def subir_a_hdfs(local_file: str, hdfs_dir: str) -> None:
    """Copia un archivo local a HDFS dentro del contenedor namenode."""
    if shutil.which("docker") is None:
        raise RuntimeError("Docker no está disponible en el PATH.")

    # El fichero se copia primero al contenedor y después se escribe en HDFS.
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

# subir_a_hdfs: utiliza `docker cp` + `hdfs dfs -put -f` para asegurar que
# el fichero quede disponible en HDFS aunque ya existiera previamente.

def fetch_historico(horas: int = 24) -> dict:
    """Histórico de calidad del aire para las últimas `horas` horas."""
    # La API devuelve una ventana temporal cerrada para alimentar los batch.
    url = f"{BASE_URL}/air_pollution/history"
    ahora = datetime.now(tz=timezone.utc)
    end_ts   = int(ahora.timestamp())
    start_ts = int((ahora - timedelta(hours=horas)).timestamp())
    params = {
        "lat":   LAT,
        "lon":   LON,
        "start": start_ts,
        "end":   end_ts,
        "appid": API_KEY,
    }
    # Log de la petición (útil para debugging y auditoría de ingestas)
    log.info("GET %s (histórico %dh)", url, horas)
    resp = requests.get(url, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


# Guardado local + HDFS

def guardar_json(datos: list[dict], sufijo: str) -> str:
    # Se conserva una copia local y también se replica en HDFS.
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    ts = datetime.now(tz=timezone.utc).strftime("%Y%m%d_%H%M")
    filepath = os.path.join(OUTPUT_DIR, f"openweather_{sufijo}_{ts}.json")
    total_registros = len(datos.get("list", []))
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
        raw_historico = fetch_historico(horas=24)
        guardar_json(raw_historico, "historico_24h")
        print("Ingesta OpenWeather completada.")
    except requests.HTTPError as e:
        print(f"Error HTTP (histórico): {e}")
    except Exception as e:
        print(f"Error inesperado (histórico): {e}")


if __name__ == "__main__":
    main()
