"""
generar_datos_historicos.py
===========================
Genera 3 meses de datos históricos sintéticos para los 7 procesos batch.

Simula lo que el pipeline real (sensores → streaming → HDFS) produciría a lo
largo de 90 días y deja los ficheros JSONL directamente en las rutas HDFS que
leen los Procesos 1-7. Útil para alimentar los dashboards históricos de Grafana
sin esperar semanas a que el streaming acumule datos reales.

Carpetas HDFS que se pueblan:
  /procesado/sensores/electrico/      → Proceso 1
  /procesado/sensores/trafico/        → Procesos 2 y 6
  /procesado/sensores/contaminacion/  → Proceso 5
  /procesado/sensores/ruido/          → Proceso 7
  /procesado/apis/ree/balance/        → Proceso 3
  /procesado/apis/openmeteo/          → Procesos 6 y 7 (JOIN interno)
  /errores/agua/                      → Proceso 4
  /errores/electrico/                 → Proceso 4

Cómo se ejecuta (desde PowerShell, raíz del proyecto):
  python scripts/spark/historico/generar_datos_historicos.py

Lo que hace:
  1. Genera ficheros JSONL en ./datos_historicos/ (un fichero por carpeta de
     destino, con todos los registros de los 90 días dentro).
  2. Detecta el contenedor namenode (namenode o namenode_SVS) y sube cada
     fichero a su carpeta HDFS correspondiente con docker cp + hdfs dfs -put.
  3. Resume al final cuántos registros ha escrito en cada destino.

Si Docker no está disponible, el script genera los ficheros igualmente en
local y el usuario los sube a HDFS manualmente.

Esquemas JSONL (idénticos a los que escribe el pipeline real):

  electrico (procesado/sensores/electrico/):
    {hora_local, zona, consumo_medio_kw, consumo_max_kw, tension_media_v}

  trafico (procesado/sensores/trafico/):
    {hora_local, zona, velocidad_media_hora, vehiculos_hora, congestion_media_hora}

  contaminacion (procesado/sensores/contaminacion/):
    {hora_local, zona, pm2_5_medio, no2_medio, co_max}

  ruido (procesado/sensores/ruido/):
    {hora_local, zona, leq_1h_db}

  ree balance (procesado/apis/ree/balance/):
    {hora_local, tipo_grupo, tipo_fuente, group_id, valor_mwh, porcentaje}

  openmeteo (procesado/apis/openmeteo/):
    {hora_local, temperature_2m, precipitation, windspeed_10m,
     winddirection_10m, relativehumidity_2m, weathercode}

  errores agua/electrico (errores/{agua,electrico}/):
    Esquema del Proceso 4 — con tipo_error, tipo_alerta, ts_alerta, zona,
    id_sensor y campos del propio mensaje crudo.
"""

from __future__ import annotations

import json
import math
import os
import random
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Este script genera datos históricos sintéticos para todos los procesos batch
# del proyecto. Los comentarios inline explican las secciones clave:
# - configuración (periodo, salidas)
# - catálogos de zonas
# - patrones horarios y estacionales
# - generadores por sensor/servicio
# - escritura local de JSONL y subida a HDFS via Docker

# ─────────────────────────────────────────────
# Configuración
# ─────────────────────────────────────────────

DIAS_HISTORICO    = 90               # 3 meses
SEMILLA           = 20260317         # determinista entre ejecuciones
HORA_FIN          = datetime.now().replace(minute=0, second=0, microsecond=0)
HORA_INICIO       = HORA_FIN - timedelta(days=DIAS_HISTORICO)

LOCAL_OUT         = Path(__file__).resolve().parent / "datos_historicos"

# Probabilidades de errores técnicos por día y sensor (igual que sensores reales).
PROB_ERROR_AGUA_DIA      = 0.18      # ~0.7 errores/día en la red de 8 nodos
PROB_ERROR_ELECTRICO_DIA = 0.20      # ~1.4 errores/día en la red de 7 zonas

random.seed(SEMILLA)

# Nota: usamos una semilla fija para que la generación sea reproducible entre
# ejecuciones, lo que facilita pruebas y comparaciones en los dashboards.

# ─────────────────────────────────────────────
# Catálogos de zonas (idénticos a los sensores reales)
# ─────────────────────────────────────────────

ZONAS_ELECTRICO = [
    {"sensor_idx": 1, "zona": "Triana",          "tipo_zona": "residencial", "base_kw": 320},
    {"sensor_idx": 2, "zona": "Nervion",         "tipo_zona": "residencial", "base_kw": 340},
    {"sensor_idx": 3, "zona": "Macarena",        "tipo_zona": "residencial", "base_kw": 300},
    {"sensor_idx": 4, "zona": "Centro",          "tipo_zona": "residencial", "base_kw": 360},
    {"sensor_idx": 5, "zona": "Heliopolis",      "tipo_zona": "residencial", "base_kw": 280},
    {"sensor_idx": 6, "zona": "Poligono_Sur",    "tipo_zona": "residencial", "base_kw": 260},
    {"sensor_idx": 7, "zona": "Poligono_Norte",  "tipo_zona": "industrial",  "base_kw": 420},
]

ZONAS_TRAFICO = [
    {"sensor_idx": 1, "zona": "Nervion",      "vehiculos_base": 38},
    {"sensor_idx": 2, "zona": "Triana",       "vehiculos_base": 34},
    {"sensor_idx": 3, "zona": "Centro",       "vehiculos_base": 29},
    {"sensor_idx": 4, "zona": "Macarena",     "vehiculos_base": 31},
    {"sensor_idx": 5, "zona": "Los_Remedios", "vehiculos_base": 28},
    {"sensor_idx": 6, "zona": "Heliopolis",   "vehiculos_base": 24},
]

ZONAS_CONTAMINACION = [
    {"sensor_idx": 1, "zona": "Poligono_Sur", "factor": 1.20},
    {"sensor_idx": 2, "zona": "Nervion",      "factor": 1.10},
    {"sensor_idx": 3, "zona": "Centro",       "factor": 1.00},
    {"sensor_idx": 4, "zona": "Triana",       "factor": 0.95},
    {"sensor_idx": 5, "zona": "Macarena",     "factor": 1.05},
    {"sensor_idx": 6, "zona": "Alameda",      "factor": 0.90},
]

ZONAS_RUIDO = [
    {"sensor_idx": 1, "zona": "Alameda",      "base_db": 64.0, "nocturna": True},
    {"sensor_idx": 2, "zona": "Triana",       "base_db": 59.5, "nocturna": True},
    {"sensor_idx": 3, "zona": "Centro",       "base_db": 61.0, "nocturna": True},
    {"sensor_idx": 4, "zona": "Nervion",      "base_db": 56.5, "nocturna": False},
    {"sensor_idx": 5, "zona": "Los_Remedios", "base_db": 54.0, "nocturna": False},
    {"sensor_idx": 6, "zona": "Macarena",     "base_db": 57.5, "nocturna": False},
]

ZONAS_AGUA = [
    {"sensor_idx": 1, "zona": "Triana"},
    {"sensor_idx": 2, "zona": "Nervion"},
    {"sensor_idx": 3, "zona": "Macarena"},
    {"sensor_idx": 4, "zona": "Los_Remedios"},
    {"sensor_idx": 5, "zona": "Heliopolis"},
    {"sensor_idx": 6, "zona": "Centro"},
    {"sensor_idx": 7, "zona": "Poligono_Norte"},
    {"sensor_idx": 8, "zona": "Macarena"},
]

VELOCIDAD_LIBRE_KMH = 50.0


# ─────────────────────────────────────────────
# Patrones temporales (factor por hora del día)
# ─────────────────────────────────────────────

def factor_horario_electrico(tipo_zona: str, hora: int) -> float:
    # Devuelve un multiplicador horario para consumo eléctrico según tipo de zona.
    # Valores >1 incrementan la demanda simulada, <1 la reducen.
    if tipo_zona == "industrial":
        if 8 <= hora < 18:
            return random.uniform(1.05, 1.20)
        if 0 <= hora < 6:
            return random.uniform(0.80, 0.95)
        return random.uniform(0.90, 1.05)
    if 8 <= hora < 10 or 20 <= hora < 22:
        return random.uniform(1.18, 1.38)
    if 2 <= hora < 6:
        return random.uniform(0.60, 0.82)
    return random.uniform(0.88, 1.08)


def factor_horario_trafico(hora: int) -> float:
    # Multiplicadores que modelan hora punta y horas de baja circulación
    if (8 <= hora < 10) or (17 <= hora < 20):
        return random.uniform(1.35, 1.60)
    if 0 <= hora < 6:
        return random.uniform(0.45, 0.70)
    return random.uniform(0.85, 1.10)


def factor_horario_contaminacion(hora: int) -> float:
    # Patrón horario para contaminantes: picos en mañanas y tardes
    if (7 <= hora < 10) or (18 <= hora < 21):
        return random.uniform(1.40, 1.80)
    if 0 <= hora < 6:
        return random.uniform(0.50, 0.70)
    return random.uniform(0.85, 1.10)


def factor_horario_ruido(hora: int, nocturna: bool) -> float:
    # Comportamiento distinto para zonas 'nocturnas' (ocio): más ruido tarde/noche
    if 23 <= hora or hora < 3:
        return random.uniform(1.20, 1.55) if nocturna else random.uniform(0.85, 1.10)
    if 20 <= hora < 23:
        return random.uniform(1.05, 1.30) if nocturna else random.uniform(0.95, 1.15)
    if 3 <= hora < 7:
        return random.uniform(0.65, 0.85)
    if 7 <= hora < 16:
        return random.uniform(0.80, 1.00)
    if 16 <= hora < 20:
        return random.uniform(0.95, 1.20)
    return random.uniform(0.85, 1.05)


def factor_estacional_meteo(dia_del_año: int) -> dict:
    """Devuelve temperaturas y precipitación esperadas según estación.
    Aproximación simple basada en el día del año (Sevilla)."""
    # Pico verano: ~día 200 (mediados de julio). Mínimo invierno: ~día 15.
    fase = math.sin((dia_del_año - 100) * 2 * math.pi / 365)
    temp_base = 20.0 + 12.0 * fase    # 8°C invierno - 32°C verano
    prob_lluvia = 0.32 - 0.22 * fase  # invierno 0.54, verano 0.10
    return {"temp_base": temp_base, "prob_lluvia": max(0.05, prob_lluvia)}

# Esta función aproxima la estacionalidad (verano más cálido, menos lluvia;
# invierno más frío, más probabilidad de lluvia). Se usa para condicionar
# generadores horarios y simular olas de calor/lluvia.


# ─────────────────────────────────────────────
# Generadores horarios
# ─────────────────────────────────────────────

def isoformat_naive(dt: datetime) -> str:
    """ISO 8601 sin zona — formato que produce date_trunc('hour', ...) en
    Europe/Madrid y que leen los procesos."""
    return dt.strftime("%Y-%m-%dT%H:%M:%S")

# Los generadores siguientes crean listas de diccionarios con el esquema
# esperado por los procesos batch. Cada función trabaja a nivel de hora.


def generar_registros_electrico(t: datetime) -> list[dict]:
    # Genera un registro por cada zona eléctrica definida en `ZONAS_ELECTRICO`.
    out = []
    for z in ZONAS_ELECTRICO:
        f = factor_horario_electrico(z["tipo_zona"], t.hour)
        # Ola de calor ocasional ×1.1, agrupada
        if t.hour >= 12 and random.random() < 0.04:
            f *= 1.10
        consumo_medio = round(z["base_kw"] * f, 1)
        consumo_max   = round(consumo_medio * random.uniform(1.04, 1.18), 1)
        tension_media = round(random.uniform(224.0, 233.0), 1)
        out.append({
            "hora_local":       isoformat_naive(t),
            "zona":             z["zona"],
            "consumo_medio_kw": consumo_medio,
            "consumo_max_kw":   consumo_max,
            "tension_media_v":  tension_media,
        })
    return out


def generar_registros_trafico(t: datetime, lluvia: bool) -> list[dict]:
    # La lluvia incrementa la congestión esperada -> multiplicador aplicado
    factor_lluvia = 1.25 if lluvia else 1.0
    out = []
    for z in ZONAS_TRAFICO:
        f = factor_horario_trafico(t.hour) * factor_lluvia
        vehiculos_hora = int(z["vehiculos_base"] * 360 * f * random.uniform(0.92, 1.08))
        # velocidad inversamente correlacionada con volumen, con suelo en 4 km/h
        velocidad_media = max(4.0, 58.0 - (vehiculos_hora / 360) * random.uniform(0.85, 1.05))
        velocidad_media = round(velocidad_media, 1)
        congestion = round((1 - velocidad_media / VELOCIDAD_LIBRE_KMH) * 100, 1)
        congestion = max(0.0, min(100.0, congestion))
        out.append({
            "hora_local":            isoformat_naive(t),
            "zona":                  z["zona"],
            "velocidad_media_hora":  velocidad_media,
            "vehiculos_hora":        vehiculos_hora,
            "congestion_media_hora": congestion,
        })
    return out


def generar_registros_contaminacion(t: datetime, lluvia: bool) -> list[dict]:
    # Si llueve, los contaminantes suelen dispersarse menos (arrastre),
    # por eso reducimos algunos valores.
    arrastre = 0.75 if lluvia else 1.0
    out = []
    for z in ZONAS_CONTAMINACION:
        f = factor_horario_contaminacion(t.hour) * z["factor"] * arrastre
        pm25 = round(random.uniform(3.0, 10.0) * f, 1)
        no2  = round(random.uniform(5.0, 20.0) * f, 1)
        co   = round(random.uniform(150.0, 350.0) * f, 1)
        # Episodios sostenidos: ~1% de las horas, PM2.5 elevado durante varias horas
        if random.random() < 0.012:
            pm25 = round(random.uniform(52.0, 78.0), 1)
        co_max = round(co * random.uniform(1.05, 1.18), 1)
        out.append({
            "hora_local":  isoformat_naive(t),
            "zona":        z["zona"],
            "pm2_5_medio": pm25,
            "no2_medio":   no2,
            "co_max":      co_max,
        })
    return out


def generar_registros_ruido(t: datetime) -> list[dict]:
    # Factor de fin de semana para ruido nocturno en zonas de ocio
    finde = t.weekday() in (4, 5) and (t.hour >= 22 or t.hour < 3)
    factor_finde = random.uniform(1.10, 1.25) if finde else 1.0
    out = []
    for z in ZONAS_RUIDO:
        f = factor_horario_ruido(t.hour, z["nocturna"]) * factor_finde
        leq = z["base_db"] * f + random.uniform(-2.0, 2.0)
        leq = max(35.0, min(leq, 95.0))
        out.append({
            "hora_local": isoformat_naive(t),
            "zona":       z["zona"],
            "leq_1h_db":  round(leq, 1),
        })
    return out


def generar_registros_openmeteo(t: datetime, lluvia: bool, temp_base: float) -> list[dict]:
    # Una sola fila por hora — no por zona
    hora = t.hour
    # Patrón diario: pico tarde, mínimo madrugada
    variacion_hora = -5.0 * math.cos((hora - 4) * math.pi / 12)
    temp = round(temp_base + variacion_hora + random.uniform(-1.5, 1.5), 1)
    if lluvia:
        precip = round(random.uniform(0.4, 6.0), 1)
        # Códigos WMO de lluvia
        weathercode = random.choice([61, 63, 65, 80, 81])
    else:
        precip = 0.0
        # Cielos sin precipitación
        weathercode = random.choice([0, 1, 2, 3, 45])
    return [{
        "hora_local":           isoformat_naive(t),
        "temperature_2m":       temp,
        "precipitation":        precip,
        "windspeed_10m":        round(random.uniform(3.0, 22.0), 1),
        "winddirection_10m":    random.randint(0, 360),
        "relativehumidity_2m":  random.randint(35, 90),
        "weathercode":          weathercode,
    }]

# generar_registros_ree_dia: produce 4 filas diarias simplificadas que
# modelan fracciones de generación renovable y no renovable para REE.


def generar_registros_ree_dia(t_dia: datetime) -> list[dict]:
    """REE balance es diario: 4 filas (2 grupos × 2 fuentes simplificadas)."""
    fase = math.sin((t_dia.timetuple().tm_yday - 100) * 2 * math.pi / 365)
    # Más renovable en primavera y otoño (vientos), un poco menos verano (poco viento, mucho gas)
    fraccion_renovable = 0.50 + 0.18 * fase + random.uniform(-0.06, 0.06)
    fraccion_renovable = max(0.30, min(0.85, fraccion_renovable))
    demanda_total = random.uniform(540_000, 820_000)  # MWh/día
    mwh_renov     = demanda_total * fraccion_renovable
    mwh_no_renov  = demanda_total * (1 - fraccion_renovable)
    ts = isoformat_naive(t_dia)
    return [
        {"hora_local": ts, "tipo_grupo": "Renovable",     "tipo_fuente": "Eolica",
         "group_id": "Renovable",     "valor_mwh": round(mwh_renov * 0.65, 1),
         "porcentaje": round(0.65 * fraccion_renovable, 4)},
        {"hora_local": ts, "tipo_grupo": "Renovable",     "tipo_fuente": "Solar fotovoltaica",
         "group_id": "Renovable",     "valor_mwh": round(mwh_renov * 0.35, 1),
         "porcentaje": round(0.35 * fraccion_renovable, 4)},
        {"hora_local": ts, "tipo_grupo": "No-Renovable",  "tipo_fuente": "Ciclo combinado",
         "group_id": "No-Renovable",  "valor_mwh": round(mwh_no_renov * 0.55, 1),
         "porcentaje": round(0.55 * (1 - fraccion_renovable), 4)},
        {"hora_local": ts, "tipo_grupo": "No-Renovable",  "tipo_fuente": "Nuclear",
         "group_id": "No-Renovable",  "valor_mwh": round(mwh_no_renov * 0.45, 1),
         "porcentaje": round(0.45 * (1 - fraccion_renovable), 4)},
    ]


# ─────────────────────────────────────────────
# Generadores de errores (irregulares, no horarios)
# ─────────────────────────────────────────────

def generar_errores_agua_dia(t_dia: datetime) -> list[dict]:
    """Errores técnicos del sensor de agua: caudal o pH fuera de rango físico."""
    out = []
    for z in ZONAS_AGUA:
        if random.random() >= PROB_ERROR_AGUA_DIA:
            continue
        # 1-4 errores en una franja del día
        n = random.randint(1, 4)
        hora_base = random.randint(0, 23)
        for _ in range(n):
            t = t_dia.replace(hour=hora_base, minute=random.randint(0, 59),
                              second=random.randint(0, 59))
            # Tipo de error físico
            if random.random() < 0.5:
                caudal = round(random.uniform(-20.0, -0.5), 1)
                ph     = round(random.uniform(6.8, 7.5), 2)
            else:
                caudal = round(random.uniform(50.0, 120.0), 1)
                ph     = round(random.choice([random.uniform(-2.0, -0.1),
                                              random.uniform(14.1, 16.0)]), 2)
            out.append({
                "id_sensor":   f"agua_{z['sensor_idx']:03d}",
                "zona":        z["zona"],
                "presion_bar": round(random.uniform(1.5, 4.0), 2),
                "caudal_lts_s": caudal,
                "ph":          ph,
                "timestamp":   t.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00",
                "tipo_error":  "sensor_agua",
                "tipo_alerta": "error_tecnico_agua",
                "severidad":   "ERROR",
                "ts_alerta":   t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            })
    return out


def generar_errores_electrico_dia(t_dia: datetime) -> list[dict]:
    """Errores técnicos del sensor eléctrico: consumo/tensión/frecuencia fuera de rango."""
    out = []
    for z in ZONAS_ELECTRICO:
        if random.random() >= PROB_ERROR_ELECTRICO_DIA:
            continue
        n = random.randint(1, 5)
        hora_base = random.randint(0, 23)
        for _ in range(n):
            t = t_dia.replace(hour=hora_base, minute=random.randint(0, 59),
                              second=random.randint(0, 59))
            tipo = random.choice(["consumo", "tension", "frecuencia"])
            consumo    = round(random.uniform(180.0, 600.0), 1)
            tension    = round(random.uniform(221.0, 236.0), 1)
            frecuencia = round(random.uniform(49.9, 50.1), 2)
            if tipo == "consumo":
                consumo = round(random.choice([random.uniform(-120.0, -1.0),
                                               random.uniform(1000.5, 1200.0)]), 1)
            elif tipo == "tension":
                tension = round(random.choice([random.uniform(150.0, 199.5),
                                               random.uniform(250.5, 270.0)]), 1)
            else:
                frecuencia = round(random.choice([random.uniform(47.0, 48.9),
                                                  random.uniform(51.1, 52.5)]), 2)
            out.append({
                "id_sensor":     f"elec_{z['sensor_idx']:03d}",
                "zona":          z["zona"],
                "tipo_zona":     z["tipo_zona"],
                "consumo_kw":    consumo,
                "tension_v":     tension,
                "frecuencia_hz": frecuencia,
                "timestamp":     t.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00",
                "tipo_error":    "sensor_electrico",
                "tipo_alerta":   "error_tecnico_electrico",
                "severidad":     "ERROR",
                "ts_alerta":     t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
            })
    return out


# ─────────────────────────────────────────────
# Escritura local y subida a HDFS
# ─────────────────────────────────────────────

def escribir_jsonl(registros: list[dict], destino: Path) -> None:
    # Escribe una lista de diccionarios en formato JSONL (una línea = un JSON).
    destino.parent.mkdir(parents=True, exist_ok=True)
    with destino.open("w", encoding="utf-8") as f:
        for r in registros:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

# La función `detectar_namenode` intenta localizar un contenedor docker
# con un namenode activo para automatizar la subida a HDFS; si no existe,
# el script deja los ficheros en `LOCAL_OUT` para subida manual.


def detectar_namenode() -> str | None:
    """Devuelve el nombre del contenedor namenode (namenode o namenode_SVS), o None."""
    if shutil.which("docker") is None:
        return None
    forzado = os.environ.get("NAMENODE_CONTAINER", "").strip()
    if forzado:
        return forzado
    try:
        out = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True, text=True, check=True,
        )
        nombres = {ln.strip() for ln in out.stdout.splitlines() if ln.strip()}
        for c in ("namenode_SVS", "namenode"):
            if c in nombres:
                return c
        return None
    except Exception:
        return None


def subir_a_hdfs(local_file: Path, hdfs_dir: str, namenode: str) -> bool:
    """Copia un fichero local a HDFS pasando por el contenedor namenode."""
    try:
        remote_tmp = f"/tmp/{local_file.name}"
        subprocess.run(
            ["docker", "cp", str(local_file), f"{namenode}:{remote_tmp}"],
            check=True, capture_output=True,
        )
        subprocess.run(
            ["docker", "exec", namenode, "hdfs", "dfs", "-mkdir", "-p", hdfs_dir],
            check=True, capture_output=True,
        )
        subprocess.run(
            ["docker", "exec", namenode, "hdfs", "dfs", "-put", "-f",
             remote_tmp, hdfs_dir],
            check=True, capture_output=True,
        )
        subprocess.run(
            ["docker", "exec", namenode, "rm", "-f", remote_tmp],
            capture_output=True,
        )
        return True
    except subprocess.CalledProcessError as e:
        print(f"  [ERROR HDFS] {local_file.name}: {e.stderr.decode('utf-8')[:200]}")
        return False

# Main: orquesta generación, escritura local y, si es posible, subida a HDFS.
# Muestra instrucciones para subir manualmente si Docker/namenode no están disponibles.


# ─────────────────────────────────────────────
# Main — orquestación
# ─────────────────────────────────────────────

def main():
    print("=" * 72)
    print("Generación de datos históricos sintéticos para los Procesos 1-7")
    print("=" * 72)
    print(f"Período:          {HORA_INICIO:%Y-%m-%d} → {HORA_FIN:%Y-%m-%d} "
          f"({DIAS_HISTORICO} días)")
    print(f"Carpeta local:    {LOCAL_OUT}")
    print()

    # Limpiar salida local de ejecuciones anteriores
    if LOCAL_OUT.exists():
        shutil.rmtree(LOCAL_OUT)
    LOCAL_OUT.mkdir(parents=True)

    # Acumuladores por destino
    electrico, trafico, contaminacion, ruido = [], [], [], []
    openmeteo, ree_balance = [], []
    errores_agua, errores_electrico = [], []

    # Bucle hora a hora
    t = HORA_INICIO
    n_horas = 0
    while t < HORA_FIN:
        meteo_dia = factor_estacional_meteo(t.timetuple().tm_yday)
        lluvia = random.random() < (meteo_dia["prob_lluvia"] / 24)  # prob por hora

        electrico.extend(generar_registros_electrico(t))
        trafico.extend(generar_registros_trafico(t, lluvia))
        contaminacion.extend(generar_registros_contaminacion(t, lluvia))
        ruido.extend(generar_registros_ruido(t))
        openmeteo.extend(generar_registros_openmeteo(t, lluvia, meteo_dia["temp_base"]))

        # REE balance — una vez al día a las 00:00
        if t.hour == 0:
            ree_balance.extend(generar_registros_ree_dia(t))
            errores_agua.extend(generar_errores_agua_dia(t))
            errores_electrico.extend(generar_errores_electrico_dia(t))

        t += timedelta(hours=1)
        n_horas += 1

    print(f"Generadas {n_horas} horas:")
    print(f"  - {len(electrico):>7} registros eléctricos")
    print(f"  - {len(trafico):>7} registros tráfico")
    print(f"  - {len(contaminacion):>7} registros contaminación")
    print(f"  - {len(ruido):>7} registros ruido")
    print(f"  - {len(openmeteo):>7} registros open-meteo")
    print(f"  - {len(ree_balance):>7} registros REE balance")
    print(f"  - {len(errores_agua):>7} errores agua")
    print(f"  - {len(errores_electrico):>7} errores eléctrico")
    print()

    # Mapeo de destinos: (acumulador, fichero local, ruta HDFS)
    salidas = [
        (electrico,          "electrico.jsonl",           "/procesado/sensores/electrico"),
        (trafico,            "trafico.jsonl",             "/procesado/sensores/trafico"),
        (contaminacion,      "contaminacion.jsonl",       "/procesado/sensores/contaminacion"),
        (ruido,              "ruido.jsonl",               "/procesado/sensores/ruido"),
        (openmeteo,          "openmeteo.jsonl",           "/procesado/apis/openmeteo"),
        (ree_balance,        "ree_balance.jsonl",         "/procesado/apis/ree/balance"),
        (errores_agua,       "errores_agua.jsonl",        "/errores/agua"),
        (errores_electrico,  "errores_electrico.jsonl",   "/errores/electrico"),
    ]

    # Escribir ficheros locales
    print("Escribiendo ficheros locales...")
    for registros, nombre_fichero, _ in salidas:
        destino = LOCAL_OUT / nombre_fichero
        escribir_jsonl(registros, destino)
        print(f"  {destino}  ({destino.stat().st_size / 1024:.1f} KB)")
    print()

    # Subir a HDFS si Docker está disponible
    namenode = detectar_namenode()
    if namenode is None:
        print("Docker no está disponible o no se ha encontrado un contenedor namenode.")
        print(f"Los ficheros JSONL quedan en {LOCAL_OUT} para que los subas manualmente.")
        print()
        print("Para subirlos a mano (PowerShell), repite con cada fichero:")
        print("  docker cp <fichero_local> namenode_SVS:/tmp/")
        print("  docker exec namenode_SVS hdfs dfs -mkdir -p <ruta_hdfs>")
        print("  docker exec namenode_SVS hdfs dfs -put -f /tmp/<fichero> <ruta_hdfs>")
        return 0

    print(f"Subiendo a HDFS vía contenedor '{namenode}'...")
    n_ok, n_err = 0, 0
    for _, nombre_fichero, hdfs_dir in salidas:
        local = LOCAL_OUT / nombre_fichero
        ok = subir_a_hdfs(local, hdfs_dir, namenode)
        if ok:
            print(f"  ✓ {local.name:<32} → hdfs://{hdfs_dir}/")
            n_ok += 1
        else:
            print(f"  ✗ {local.name:<32} → hdfs://{hdfs_dir}/")
            n_err += 1

    print()
    print("=" * 72)
    print(f"Resumen: {n_ok} subidas correctas, {n_err} con error.")
    print("=" * 72)

    if n_err == 0:
        print("\nDatos históricos listos en HDFS. Ya puedes ejecutar la Fase 5")
        print("(scripts proceso1_*.py a proceso7_*.py) y los dashboards históricos")
        print("de Grafana mostrarán datos.")
    return 0 if n_err == 0 else 1


if __name__ == "__main__":
    sys.exit(main())