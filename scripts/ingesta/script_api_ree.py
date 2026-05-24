"""
script_api_ree.py
=================
Ingesta de la API de Red Eléctrica de España (REE).
Descarga la respuesta cruda de balance eléctrico y precio de mercado
horario, y la guarda tal cual en data/raw/apis/ree/{balance,precio}/.

Endpoints activos:
    - balance-electrico      → time_trunc=day,  ventana 30 días
    - precios-mercados-...   → time_trunc=hour, ventana 24h

Frecuencia de ejecución recomendada: cada hora (cron o scheduler).

Este archivo contiene comentarios inline (#) explicativos para cada
bloque funcional: detección del contenedor namenode, subida a HDFS,
calculo de ventanas temporales, descarga del endpoint y guardado.
"""

import os
import json
import logging
import shutil
import subprocess
from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo  # Python 3.9+
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

# ---------------------------------------------------------------------------
# Configuración general de la ingesta
# ---------------------------------------------------------------------------

# URL base de los endpoints públicos de REE
BASE_URL        = "https://apidatos.ree.es/es/datos"

# Carpeta local donde se guardan los JSON descargados antes de subirlos
OUTPUT_DIR_BASE = os.path.join("data", "raw", "apis", "ree")

# Ruta destino en HDFS donde colocamos los ficheros para que Spark/Hadoop
# los procese posteriormente. Debe existir o crearse con permisos adecuados.
HDFS_DIR_BASE   = "/raw/apis/ree"

# Zona horaria usada por REE: la API publica en hora local española
ZONA_REE        = ZoneInfo("Europe/Madrid")   # REE publica en hora española (CET/CEST)

# Logger: mensajes informativos para tracing y debugging
logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [REE] %(levelname)s — %(message)s",
)
log = logging.getLogger(__name__)


def get_namenode_container() -> str:
    """Devuelve el nombre del contenedor namenode activo.

    Comportamiento:
    1. Si la variable de entorno `NAMENODE_CONTAINER` está definida, se
       devuelve su valor (permite entornos con nombres personalizados).
    2. Si no, lista los contenedores Docker en ejecución y busca los
       nombres habituales usados en este proyecto: `namenode` o
       `namenode_SVS`.
    3. Si ninguno está activo, se lanza un error descriptivo para que el
       llamador pueda manejarlo (o el operador lo corrija).
    """

    # 1) Comprobar override por entorno (útil en CI o si el contenedor tiene otro nombre)
    container_name = os.environ.get("NAMENODE_CONTAINER", "").strip()
    if container_name:
        # Retornamos inmediatamente; el usuario ha declarado explícitamente el contenedor
        return container_name

    # 2) Intentar detectar automáticamente entre los nombres más comunes
    # Ejecutamos `docker ps` y parseamos los nombres de contenedor activos.
    result = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
        check=True,
    )
    active_names = {line.strip() for line in result.stdout.splitlines() if line.strip()}

    # Buscar los candidatos conocidos y devolver el primero que esté activo
    for candidate in ("namenode", "namenode_SVS"):
        if candidate in active_names:
            return candidate

    # 3) Si no se encuentra ninguno, avisar claramente
    raise RuntimeError("No se ha encontrado un contenedor namenode activo.")


def subir_a_hdfs(local_file: str, hdfs_dir: str) -> None:
    """Copia un archivo local a HDFS dentro del contenedor namenode.

    Pasos realizados:
    1. Verificar que `docker` está disponible en PATH.
    2. Determinar el nombre del contenedor namenode activo.
    3. Copiar el fichero local al contenedor (`/tmp/`), crear la carpeta HDFS
       de destino si no existe y ejecutar `hdfs dfs -put -f` para forzar
       la inserción (sobrescribe si ya existía).
    4. Limpiar el fichero temporal dentro del contenedor.
    """

    # 1) Requerimos docker disponible para el flujo de copia
    if shutil.which("docker") is None:
        raise RuntimeError("Docker no está disponible en el PATH.")

    # 2) Resolver el nombre del contenedor namenode (puede lanzar RuntimeError)
    container_name = get_namenode_container()

    # Ruta temporal dentro del contenedor donde dejaremos el fichero
    remote_path = f"/tmp/{Path(local_file).name}"

    # 3a) Copiar el fichero local al contenedor (docker cp)
    subprocess.run(["docker", "cp", local_file, f"{container_name}:{remote_path}"], check=True)

    # 3b) Asegurar que el directorio HDFS existe (mkdir -p)
    subprocess.run(
        ["docker", "exec", container_name, "hdfs", "dfs", "-mkdir", "-p", hdfs_dir],
        check=True,
    )

    # 3c) Mover el fichero al HDFS de destino; -f para forzar reemplazo si ya existía
    subprocess.run(
        ["docker", "exec", container_name, "hdfs", "dfs", "-put", "-f", remote_path, hdfs_dir],
        check=True,
    )

    # 4) Borrar el fichero temporal dentro del contenedor (silencioso si falla)
    subprocess.run(["docker", "exec", container_name, "rm", "-f", remote_path], check=False)

# Tabla de definición de cada endpoint:
# (nombre_archivo, subcarpeta HDFS, ruta_endpoint, granularidad, ventana_dias)
#
# balance-electrico:
#   - Se publica una vez al día, por eso usa granularidad "day".
#   - Se consulta con una ventana amplia de 30 días para tener histórico.
#
# precios-mercados-tiempo-real:
#   - Es horario, así que necesita granularidad "hour".
#   - Se limita a 24h para mantener la consulta ligera y alineada con el JOIN.

ENDPOINTS = [
    ("balance_electrico", "balance", "balance/balance-electrico",              "day",  30),
    ("precio_mercado",    "precio",  "mercados/precios-mercados-tiempo-real",  "hour",  1),
]


def get_ventana(dias: int) -> tuple[str, str]:
    """
    Devuelve (start_date, end_date) en hora española.
    Se resta 30 min al instante actual para dar margen al retardo de
    publicación de REE (~15-30 min sobre la hora cerrada anterior).
    """
    # La ventana se calcula en hora local porque REE publica en ese huso.
    # Ahora en hora local REE (CET/CEST): restamos 30 minutos para
    # cubrir el retraso típico de publicación de REE y evitar solicitar
    # datos aún no disponibles para la hora cerrada más reciente.
    ahora  = datetime.now(tz=ZONA_REE)
    fin    = ahora - timedelta(minutes=30)
    inicio = fin   - timedelta(days=dias)

    # Formato esperado por la API: YYYY-MM-DDTHH:MM (sin segundos)
    fmt    = "%Y-%m-%dT%H:%M"
    return inicio.strftime(fmt), fin.strftime(fmt)


def fetch_endpoint(ruta: str, start_date: str, end_date: str,
                   time_trunc: str) -> dict:
    """Llama a un endpoint de REE y devuelve el JSON crudo."""
    # Se construye la URL final con parámetros de ventana y granularidad.
    url    = f"{BASE_URL}/{ruta}"
    params = {
        "start_date": start_date,
        "end_date":   end_date,
        "time_trunc": time_trunc,
    }

    # Log de la petición para trazabilidad (útil en debugging y auditoría)
    log.info("GET %s  params=%s", url, params)

    # Montar la URL completa y realizar la petición. `urlopen` se usa aquí
    # por compatibilidad con stdlib; timeout para evitar bloqueos indefinidos.
    full_url = f"{url}?{urlencode(params)}"
    with urlopen(full_url, timeout=30) as resp:
        # Decodificar la respuesta JSON y devolverla como diccionario
        return json.loads(resp.read().decode("utf-8"))


# Guardado local + HDFS

def guardar_json(datos: list[dict], nombre: str, start_date: str, subcarpeta: str) -> str:
    """Guarda la lista de registros en un fichero JSON con timestamp."""
    # Cada endpoint guarda en su propia subcarpeta para no mezclar series distintas.
    output_dir = os.path.join(OUTPUT_DIR_BASE, subcarpeta)
    hdfs_dir = f"{HDFS_DIR_BASE}/{subcarpeta}"
    total_registros = len(datos.get("included", []))

    os.makedirs(output_dir, exist_ok=True)
    # Normalizar la fecha de inicio para crear un sufijo legible en el fichero
    # Ejemplo: 20230501T1200 -> 20230501_1200
    ts       = start_date.replace(":", "").replace("-", "").replace("T", "_")
    filepath = os.path.join(output_dir, f"{nombre}_{ts}.json")

    # Escribir JSON legible con indentación para facilitar inspección manual
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(datos, f, ensure_ascii=False, indent=2)

    # Subir el fichero resultante a HDFS para que los procesos batch lo consuman
    # `subir_a_hdfs` usa `hdfs dfs -put -f` para forzar reemplazo si ya existía
    subir_a_hdfs(filepath, hdfs_dir)

    # Log informativo con ruta y número de registros detectados
    log.info("Guardado → %s  (%d registros)", filepath, total_registros)
    return filepath


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

def main():
    # Iterar sobre la tabla ENDPOINTS y procesar cada endpoint por separado.
    # Cada tupla define: (nombre_archivo, subcarpeta_hdfs, ruta_api, granularidad, dias de ventana)
    for nombre, subcarpeta, ruta, trunc, dias in ENDPOINTS:
        # Calcular ventana temporal a solicitar (start_date, end_date)
        start_date, end_date = get_ventana(dias)
        try:
            # Descargar el JSON crudo desde REE
            raw = fetch_endpoint(ruta, start_date, end_date, trunc)

            # Guardar localmente y subir a HDFS para consumo posterior
            guardar_json(raw, nombre, start_date, subcarpeta)

        except HTTPError as e:
            # Errores HTTP específicos de la petición (400/500/...)
            print(f"Error HTTP en {nombre}: {e}")
        except URLError as e:
            # Problemas de red / DNS / timeout
            print(f"Error de red en {nombre}: {e}")
        except Exception as e:
            # Cualquier otra excepción no prevista
            print(f"Error inesperado en {nombre}: {e}")

    # Mensaje final de tarea completada
    print("Ingesta REE completada.")


if __name__ == "__main__":
    main()