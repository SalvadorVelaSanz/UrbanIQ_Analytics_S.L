#!/usr/bin/env python3
"""
setup_elasticsearch.py
======================
UrbanIQ Analytics S.L. — Plataforma de Datos de Sevilla

Crea los index templates en Elasticsearch ANTES de arrancar el streaming.
Un template le dice a ES el tipo de cada campo (date, keyword, float…)
para que Grafana pueda filtrar por tiempo y hacer agregaciones correctamente.

Si no se crean los templates y el streaming llega primero, ES infiere los
tipos automáticamente y puede tipar @timestamp como 'text' en vez de 'date',
lo que rompe los filtros temporales de Grafana.

Uso desde el HOST (con ES expuesto en localhost:9200):
    python3 setup_elasticsearch.py

Uso desde DENTRO del contenedor spark-master:
    docker exec -it spark-master_SVS python3 /opt/spark/scripts/setup_elasticsearch.py
    (copia el script al contenedor primero con docker cp)
"""

import json
import sys
import urllib.request as req
import urllib.error
import os

# ES_HOST puede venir de la variable de entorno cuando se ejecuta dentro de Docker
# Por defecto usa localhost (útil si expones ES en el host), pero en Docker
# típico del proyecto se usará http://elasticsearch:9200
ES_HOST = os.environ.get("ES_HOST", "http://localhost:9200")


# 
# HELPERS
# 

def _request(method: str, url: str, body: dict = None):
    """Ejecuta una petición HTTP a Elasticsearch y devuelve el JSON de respuesta."""
    data = json.dumps(body).encode("utf-8") if body else None
    r = req.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"}
    )
    try:
        with req.urlopen(r, timeout=10) as resp:
            return json.loads(resp.read()), resp.status
    except urllib.error.HTTPError as e:
        return json.loads(e.read().decode("utf-8")), e.code


def put(url: str, body: dict, label: str):
    result, status = _request("PUT", url, body)
    if status in (200, 201):
        print(f"  [OK {status}] {label}")
    else:
        print(f"  [ERR {status}] {label}")
        print(f"           {json.dumps(result)[:200]}")


def get(url: str):
    result, status = _request("GET", url)
    return result, status


# 
# TEMPLATE 1 — alertas-sensores
#
# Escrito por: Queries 3 y 4 del streaming (alertas inmediatas + alertas con
# watermark → ES_IDX_ALERTAS). El streaming separa estas dos queries para que
# las ramas con agregación temporal no bloqueen a las inmediatas.
# Contiene:
#   · Errores técnicos de sensor (agua, eléctrico)
#   · Alertas operativas inmediatas (pH, presión, fuga, ruido, tensión, consumo)
#   · Anomalías sostenidas (congestión crítica, PM2.5 prolongado)
#
# Campos clave que Grafana usa:
#   @timestamp   → eje temporal de todos los paneles
#   severidad    → EMERGENCIA / CRITICA / ALTA / MEDIA / ERROR  (para colorear)
#   tipo_alerta  → nombre del evento  (para filtrar por tipo)
#   descripcion  → texto legible para el operador
#   zona         → zona de Sevilla  (para agrupar)
# 
TEMPLATE_ALERTAS = {
    "index_patterns": ["alertas-sensores*"],
    "priority": 100,
    "template": {
        "settings": {
            "number_of_shards": 1,
            "number_of_replicas": 0       # nodo único en lab, 0 réplicas
        },
        "mappings": {
            "properties": {
                # ── Temporales 
                "@timestamp":        {"type": "date"},   # añadido por escribir_en_es()
                "ts_alerta":         {"type": "date"},   # momento en que se generó la alerta
                "timestamp":         {"type": "date"},   # timestamp original del sensor

                # ── Clasificación de la alerta 
                "tipo_alerta":       {"type": "keyword"},   # ej: "fuga_activa_confirmada"
                "tipo_error":        {"type": "keyword"},   # ej: "sensor_agua"
                "severidad":         {"type": "keyword"},   # EMERGENCIA/CRITICA/ALTA/MEDIA/ERROR
                "descripcion":       {"type": "text"},      # texto legible para el operador

                # ── Identificación 
                "zona":              {"type": "keyword"},
                "id_sensor":         {"type": "keyword"},
                "interseccion":      {"type": "keyword"},

                # ── Métricas numéricas (presentes según el tipo de alerta) 
                "congestion_minima": {"type": "float"},
                "pm25_minimo":       {"type": "float"},
                "presion_bar":       {"type": "float"},
                "caudal_lts_s":      {"type": "float"},
                "ph":                {"type": "float"},
                "tension_v":         {"type": "float"},
                "consumo_kw":        {"type": "float"},
                "leq_30s_db":        {"type": "float"},
                "no2":               {"type": "float"},
                "congestion_pct":    {"type": "float"},
            }
        }
    }
}


# 
# TEMPLATE 2 — conocimiento-enriquecido
#
# Escrito por: Query 5 del streaming (df_todos_cruces → ES_IDX_ENRIQUECIDO)
# Contiene los 6 cruces de enriquecimiento (sensor + API en tiempo real):
#   Cruce 1 → Tráfico + Open-Meteo (precipitación + weathercode)
#   Cruce 2 → Ruido + Open-Meteo (temperatura)
#   Cruce 3 → Eléctrico + REE (precio €/MWh)
#   Cruce 4 → Eléctrico + Open-Meteo (temperatura + humedad)
#   Cruce 5 → Contaminación + OpenWeather AQ + Open-Meteo (viento)
#   Cruce 6 → Agua + Open-Meteo (temperatura)
#
# Campos clave:
#   fuente         → identifica el cruce (cruce1_trafico_meteo, cruce3_electrico_ree…)
#   clasificacion_* → resultado del enriquecimiento (ej: "congestion_lluvia")
# 
TEMPLATE_CONOCIMIENTO = {
    "index_patterns": ["conocimiento-enriquecido*"],
    "priority": 100,
    "template": {
        "settings": {
            "number_of_shards": 1,
            "number_of_replicas": 0
        },
        "mappings": {
            "properties": {
                # ── Temporales 
                "@timestamp":                    {"type": "date"},
                "timestamp":                     {"type": "date"},

                # ── Identificación del cruce 
                "fuente":                        {"type": "keyword"},
                "zona":                          {"type": "keyword"},
                "id_sensor":                     {"type": "keyword"},
                "interseccion":                  {"type": "keyword"},
                "severidad":                     {"type": "keyword"},

                # ── Cruce 1: Tráfico + Open-Meteo (precipitación + weathercode)
                "congestion_pct":                {"type": "float"},
                "vehiculos_min":                 {"type": "integer"},
                "velocidad_media_kmh":           {"type": "float"},
                "precipitation":                 {"type": "float"},
                "weathercode":                   {"type": "integer"},
                "clasificacion_congestion":      {"type": "keyword"},

                # ── Cruce 2: Ruido + Open-Meteo (temperatura) 
                "leq_30s_db":                    {"type": "float"},
                "temperature_2m":                {"type": "float"},
                "clasificacion_ruido":           {"type": "keyword"},

                # ── Cruce 3: Eléctrico + REE (precio €/MWh) 
                "consumo_kw":                    {"type": "float"},
                "consumo_mw":                    {"type": "float"},
                "precio_mwh":                    {"type": "float"},
                "coste_eur_hora":                {"type": "float"},
                "clasificacion_economica":       {"type": "keyword"},

                # ── Cruce 4: Eléctrico + Open-Meteo (temperatura + humedad) ──
                "relativehumidity_2m":           {"type": "float"},
                "clasificacion_consumo":         {"type": "keyword"},

                # ── Cruce 5: Contaminación + OpenWeather AQ + Open-Meteo (viento)
                "pm2_5":                         {"type": "float"},
                "pm10":                          {"type": "float"},
                "no2":                           {"type": "float"},
                "co":                            {"type": "float"},
                "o3":                            {"type": "float"},
                "ow_pm2_5":                      {"type": "float"},
                "ow_no2":                        {"type": "float"},
                "diff_pm25_abs":                 {"type": "float"},
                "diff_no2_abs":                  {"type": "float"},
                "winddirection_10m":             {"type": "float"},
                "clasificacion_contaminacion":   {"type": "keyword"},

                # ── Cruce 6: Agua + Open-Meteo (temperatura)
                "presion_bar":                   {"type": "float"},
                "caudal_lts_s":                  {"type": "float"},
                "clasificacion_presion":         {"type": "keyword"},
            }
        }
    }
}


# TEMPLATE 3 — historico-proceso-*
#
# Escrito por: los 7 procesos batch historicos del proyecto.
# Contiene resultados agregados por mes / semana / dia que Grafana puede leer
# directamente desde Elasticsearch usando @timestamp como campo temporal.
TEMPLATE_HISTORICOS = {
    "index_patterns": ["historico-proceso-*"],
    "priority": 90,
    "template": {
        "settings": {
            "number_of_shards": 1,
            "number_of_replicas": 0
        },
        "mappings": {
            "properties": {
                "@timestamp": {"type": "date"},
                "proceso": {"type": "keyword"},
                "mes": {"type": "date"},
                "dia": {"type": "date"},
                "semana_inicio": {"type": "date"},
                "zona": {"type": "keyword"},
                "franja_horaria": {"type": "keyword"},
                "id_sensor": {"type": "keyword"},
                "tipo_error": {"type": "keyword"},
                "tipo_grupo": {"type": "keyword"},
                "tipo_fuente": {"type": "keyword"},
                "ranking": {"type": "integer"},
                "puesto": {"type": "integer"},
                "muestras": {"type": "integer"},
                "anomalias_dia": {"type": "integer"},
                "dias_renovables_gt70": {"type": "integer"},
                "consumo_total_kwh": {"type": "double"},
                "consumo_medio_kw": {"type": "double"},
                "consumo_max_kw": {"type": "double"},
                "congestion_media": {"type": "double"},
                "congestion_media_lluvia": {"type": "double"},
                "congestion_media_seca": {"type": "double"},
                "delta_congestion": {"type": "double"},
                "correlacion_lluvia_congestion": {"type": "double"},
                "porcentaje_medio_renovable": {"type": "double"},
                "demanda_total_mwh": {"type": "double"},
                "pm2_5_medio": {"type": "double"},
                "no2_medio": {"type": "double"},
                "co_max": {"type": "double"},
                "leq_1h_db": {"type": "double"},
                "leq_media_noche_calida": {"type": "double"},
                "leq_media_noche_fria": {"type": "double"},
                "delta_leq": {"type": "double"},
                "correlacion_temp_ruido": {"type": "double"},
                "precipitation": {"type": "double"},
                "weathercode": {"type": "integer"},
                "temperature_2m": {"type": "double"},
                "lluvia_bool": {"type": "boolean"}
            }
        }
    }
}


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print(f"\n{'='*60}")
    print(f"  UrbanIQ — Setup Elasticsearch")
    print(f"  Host: {ES_HOST}")
    print(f"{'='*60}\n")

    # 1. Verificar que ES está levantado y sano
    print("1. Verificando estado del cluster...")
    try:
        health, status = get(f"{ES_HOST}/_cluster/health")
        color = health.get("status", "?")
        nodes = health.get("number_of_nodes", "?")
        print(f"  [OK] Cluster: {color} — nodos activos: {nodes}\n")
    except Exception as e:
        print(f"  [ERROR] No se puede conectar: {e}")
        print("  Asegúrate de que elasticsearch_SVS está levantado y sano.")
        print("  Comprueba con: docker compose ps")
        sys.exit(1)

    # 2. Crear los index templates
    print("2. Creando index templates...")
    put(
        f"{ES_HOST}/_index_template/template_alertas_sensores",
        TEMPLATE_ALERTAS,
        "template_alertas_sensores  → cubre índice 'alertas-sensores'"
    )
    put(
        f"{ES_HOST}/_index_template/template_conocimiento_enriquecido",
        TEMPLATE_CONOCIMIENTO,
        "template_conocimiento_enriquecido  → cubre índice 'conocimiento-enriquecido'"
    )
    put(
        f"{ES_HOST}/_index_template/template_historicos",
        TEMPLATE_HISTORICOS,
        "template_historicos  → cubre índices 'historico-proceso-*'"
    )

    # 3. Verificar que los templates se han creado
    print("\n3. Verificando templates creados...")
    for name in ["template_alertas_sensores", "template_conocimiento_enriquecido", "template_historicos"]:
        result, status = get(f"{ES_HOST}/_index_template/{name}")
        if status == 200:
            patterns = result["index_templates"][0]["index_template"]["index_patterns"]
            print(f"  [OK] {name} → patrones: {patterns}")
        else:
            print(f"  [ERR] {name} no encontrado")

    print(f"\n{'='*60}")
    print("  Setup completado.")
    print("  Siguiente paso: arranca el streaming con spark-submit.")
    print("  Los índices se crearán solos al llegar el primer batch.")
    print(f"{'='*60}\n")