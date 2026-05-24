"""
sensor_trafico.py
=================
Sensor sintético de tráfico por intersección (Sevilla).
Publica en Kafka topic: sensores-trafico
Frecuencia: cada 10 segundos.

El sensor emite lecturas físicas crudas del intervalo de 10 segundos:
  vehiculos_10s  — vehículos contados en los últimos 10 segundos
  velocidad_kmh  — velocidad media de los vehículos detectados en ese intervalo

Las métricas derivadas (vehiculos_min, velocidad_media_kmh, congestion_pct)
las produce el ETL de Spark Streaming sobre una ventana de 60 segundos (6 lecturas),
garantizando que el dato es estadísticamente representativo antes de mostrarse
en el panel o usarse en alertas.

Alertas gestionadas por Spark Streaming (no por el sensor):
  congestion_pct > 95 sostenida >10 min  →  "Congestión crítica en intersección X"
  congestion_pct > 80 + contexto meteo   →  clasificación contextual (Cruce 1)
  congestion_pct > 85 + no2 > 60        →  alerta conjunta tráfico+contaminación (Cruce 2)

────────────────────────────────────────────────────────────────────────────
EVENTO CRÍTICO PROGRAMADO — disparador de alerta sostenida para Grafana
────────────────────────────────────────────────────────────────────────────
El sensor incorpora un mecanismo de "evento crítico" periódico que fuerza
una intersección concreta a emitir velocidades < 2 km/h de forma sostenida.

Matemática del disparo:
  congestion_pct = (1 - velocidad_media_kmh / 50) * 100
  Para que Spark dispare `congestion_critica_sostenida` (umbral > 95)
  necesitamos velocidad_media_kmh < 2.5 km/h en TODAS las ventanas de 60s
  que caigan dentro de la ventana de agregación sostenida del ETL.

  Versión _2min.py: ventana sostenida = 2 minutos
  Versión producción: ventana sostenida = 10 minutos

Por eso el evento crítico debe durar más que la ventana sostenida del ETL
para que al menos una ventana completa caiga dentro del intervalo de crisis.
"""

import json
import random
import time
import os
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuración general del sensor
# ---------------------------------------------------------------------------

KAFKA_BROKER  = os.environ.get("KAFKA_BROKER", "kafka-broker-1:9092")
TOPIC         = "sensores-trafico"
INTERVALO_S   = 10
PROB_ANOMALIA = 0.06

# Campos internos de simulación que NO deben llegar al topic Kafka.
CAMPOS_INTERNOS = {"es_anomalia", "en_evento_critico"}

# Carpeta de salida local para validar datos sin Kafka y revisar el JSONL.
OUTPUT_DIR = Path(__file__).resolve().parent / "datos_sinteticos" / "trafico"

# ---------------------------------------------------------------------------
# Configuración del evento crítico programado
# ---------------------------------------------------------------------------
# Mecanismo de disparo periódico de congestión extrema sostenida para que
# Spark Streaming emita la alerta `congestion_critica_sostenida` a Elasticsearch
# y por tanto sea visible en Grafana (índice `alertas-sensores`).
#
# Cómo funciona:
#   - Cada INTERVALO_EVENTOS_S segundos arranca un evento crítico.
#   - El evento dura DURACION_EVENTO_S segundos.
#   - Durante el evento, las intersecciones cuya zona esté en ZONAS_AFECTADAS
#     emiten velocidad ≤ 2 km/h y volumen alto, produciendo congestion_pct > 96.
#   - El resto del tiempo el sensor funciona con sus patrones normales.
#
# Ajustes para la versión _2min.py del ETL:
#   - La ventana sostenida del ETL es 2 minutos, por lo que el evento debe
#     durar >= 3 min para que una ventana completa caiga dentro del evento.
#   - Por defecto: 4 minutos de evento cada 10 minutos.
#
# Ajustes para producción (streaming_sensores.py, ventana sostenida = 10 min):
#   - Cambiar DURACION_EVENTO_S a 720 (12 min) y INTERVALO_EVENTOS_S a 1800 (30 min).
# ---------------------------------------------------------------------------

EVENTO_CRITICO_ACTIVO  = True            # poner a False para desactivar la inyección
INTERVALO_EVENTOS_S    = 600             # cada 10 min se inicia un evento crítico
DURACION_EVENTO_S      = 240             # el evento dura 4 min (> ventana 2 min del ETL)
ZONAS_AFECTADAS        = {"Nervion"}     # zona(s) que entran en crisis; ampliable

# Velocidades durante el evento crítico (garantizan congestion_pct entre 96% y 98%)
VELOCIDAD_CRITICA_MIN  = 1.0             # km/h
VELOCIDAD_CRITICA_MAX  = 2.0             # km/h

# Tiempo de referencia para calcular la fase del ciclo de eventos.
# Se fija al arranque del proceso para que el primer evento ocurra al instante
# si lo deseas; cambia a `time.time() + INTERVALO_EVENTOS_S - DURACION_EVENTO_S`
# si prefieres que el primer evento comience al cabo de un ciclo completo.
TIEMPO_REFERENCIA = time.time()

# Inicializar productor Kafka (kafka-python). Si falla, el sensor sigue en local.
try:
    from kafka import KafkaProducer
    _producer_traf = KafkaProducer(
        bootstrap_servers=[s.strip() for s in KAFKA_BROKER.split(",")],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    PRODUCE_TO_KAFKA = True
except Exception:
    _producer_traf = None
    PRODUCE_TO_KAFKA = False

INTERSECCIONES = [
    {"sensor_idx": 1, "zona": "Nervion",       "interseccion": "Av_Kansas_City_C_Luis_Montoto", "vehiculos_base": 38},
    {"sensor_idx": 2, "zona": "Triana",        "interseccion": "Ronda_Triana_C_San_Jacinto",    "vehiculos_base": 34},
    {"sensor_idx": 3, "zona": "Centro",        "interseccion": "Av_Constitucion_C_Almirantazgo","vehiculos_base": 29},
    {"sensor_idx": 4, "zona": "Macarena",      "interseccion": "Ronda_Macarena_C_Resolana",     "vehiculos_base": 31},
    {"sensor_idx": 5, "zona": "Los_Remedios",  "interseccion": "Virgen_Lujan_C_Asuncion",       "vehiculos_base": 28},
    {"sensor_idx": 6, "zona": "Heliopolis",    "interseccion": "Av_Reina_Mercedes_C_Tajo",      "vehiculos_base": 24},
]

# Umbral de anomalía simulada (random, esporádica) — congestión crítica (>95%) deriva de velocidad baja
# La congestión real la calcula Spark; aquí solo simulamos velocidades anómalas
VELOCIDAD_ANOMALIA_MAX = 11.0   # km/h — umbral por debajo del cual Spark derivará congestion ~95%


def _factor_horario(hora: int) -> float:
    """Modela variación de volumen por hora (punta, valle y tramo normal)."""
    if (8 <= hora < 10) or (17 <= hora < 20):
        return random.uniform(1.35, 1.60)
    if 0 <= hora < 6:
        return random.uniform(0.45, 0.70)
    return random.uniform(0.85, 1.10)


def _en_evento_critico(zona: str, ahora_ts: float) -> bool:
    """
    Devuelve True si la zona indicada está dentro de un evento crítico programado.

    El ciclo es periódico: cada INTERVALO_EVENTOS_S segundos arranca un evento
    que dura DURACION_EVENTO_S segundos. Se calcula sin estado: la fase del
    ciclo se obtiene como módulo del tiempo transcurrido desde TIEMPO_REFERENCIA.
    """
    # El evento solo se aplica si está activado y la zona está afectada.
    if not EVENTO_CRITICO_ACTIVO:
        return False
    if zona not in ZONAS_AFECTADAS:
        return False
    fase = (ahora_ts - TIEMPO_REFERENCIA) % INTERVALO_EVENTOS_S
    return fase < DURACION_EVENTO_S


# ---------------------------------------------------------------------------
# Generador de lectura
# ---------------------------------------------------------------------------

def generar_lectura(inter: dict) -> dict:
    """Genera una lectura de tráfico (vehículos y velocidad) por intersección."""
    # UTC facilita correlación temporal con otras fuentes del proyecto.
    ahora = datetime.now(tz=timezone.utc)
    hora  = ahora.hour
    ahora_ts = ahora.timestamp()

    # ¿Estamos dentro de un evento crítico programado para esta zona?
    en_evento = _en_evento_critico(inter["zona"], ahora_ts)

    # Lluvia simulada: afecta internamente al cálculo pero NO se emite al topic.
    # El sensor de tráfico no puede detectar lluvia; esa información la aporta Open-Meteo.
    lluvia_simulada = random.random() < 0.18
    factor_lluvia   = 1.25 if lluvia_simulada else 1.0

    vehiculos = round(inter["vehiculos_base"] * _factor_horario(hora) * factor_lluvia)
    vehiculos = max(4, vehiculos)

    # velocidad_kmh es la velocidad media detectada en el intervalo de 10 segundos.
    # Se calcula a partir del volumen simulado; en un sensor real la mide el hardware directamente.
    velocidad_kmh = round(max(4.0, 58.0 - vehiculos * random.uniform(0.80, 1.10)), 1)

    es_anomalia = False

    if en_evento:
        # ── EVENTO CRÍTICO PROGRAMADO ─────────────────────────────────────
        # Inyectamos lecturas que harán que Spark derive congestion_pct > 96%
        # de forma sostenida durante toda la duración del evento.
        # Tráfico denso + velocidad casi nula → fórmula del ETL: (1 - v/50)*100
        vehiculos     = round(inter["vehiculos_base"] * random.uniform(1.70, 2.00) * factor_lluvia)
        velocidad_kmh = round(random.uniform(VELOCIDAD_CRITICA_MIN, VELOCIDAD_CRITICA_MAX), 1)
        es_anomalia   = True

    elif random.random() < PROB_ANOMALIA:
        # ── Anomalía aleatoria esporádica (comportamiento original) ───────
        # Tráfico prácticamente detenido pero por encima del umbral crítico.
        vehiculos     = round(inter["vehiculos_base"] * random.uniform(1.55, 1.90) * factor_lluvia)
        velocidad_kmh = round(random.uniform(4.0, VELOCIDAD_ANOMALIA_MAX), 1)
        es_anomalia   = True

    # La lectura incluye metadatos útiles para depuración local.
    return {
        "id_sensor":         f"traf_{inter['sensor_idx']:03d}",
        "zona":              inter["zona"],
        "interseccion":      inter["interseccion"],
        "vehiculos_10s":     int(vehiculos),       # vehículos en los últimos 10 segundos
        "velocidad_kmh":     velocidad_kmh,         # velocidad media del intervalo (km/h)
        # Formato uniforme: segundos de precisión y desplazamiento UTC explícito
        "timestamp":         ahora.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00",
        "es_anomalia":       es_anomalia,           # metadato interno de simulación — NO se envía a Kafka
        "en_evento_critico": en_evento,             # metadato interno — NO se envía a Kafka
    }


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

def main() -> None:
    """Bucle infinito: emite snapshots de tráfico y los guarda en JSONL."""
    # Se crea la carpeta local aunque el destino principal sea Kafka.
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_file = OUTPUT_DIR / "lecturas_trafico.jsonl"

    print(f"[TRAFICO] Guardando lecturas en {output_file} cada {INTERVALO_S}s ...")
    if EVENTO_CRITICO_ACTIVO:
        print(
            f"[TRAFICO] Evento crítico programado ACTIVO: "
            f"cada {INTERVALO_EVENTOS_S}s, duración {DURACION_EVENTO_S}s, "
            f"zonas={sorted(ZONAS_AFECTADAS)}"
        )
    else:
        print("[TRAFICO] Evento crítico programado DESACTIVADO.")

    # Estado para detectar transiciones (solo logging, no afecta a la lógica).
    estado_evento_previo = {zona: False for zona in ZONAS_AFECTADAS}

    while True:
        # Cada ciclo incluye una lectura de todas las intersecciones.
        batch = []
        for inter in INTERSECCIONES:
            lectura = generar_lectura(inter)
            batch.append(lectura)

            # Detección de transición entrada/salida del evento (solo zonas afectadas).
            zona = lectura["zona"]
            if zona in estado_evento_previo:
                if lectura["en_evento_critico"] and not estado_evento_previo[zona]:
                    print(f"[TRAFICO][EVENTO] >>> INICIO evento crítico en {zona} "
                          f"({DURACION_EVENTO_S}s previstos)")
                elif not lectura["en_evento_critico"] and estado_evento_previo[zona]:
                    print(f"[TRAFICO][EVENTO] <<< FIN evento crítico en {zona}")
                estado_evento_previo[zona] = lectura["en_evento_critico"]

            marca = ""
            if lectura["en_evento_critico"]:
                marca = "   *** CRISIS PROGRAMADA ***"
            elif lectura["es_anomalia"]:
                marca = "   VELOCIDAD CRITICA"
            print(
                f"  -> {lectura['zona']:<12} {lectura['vehiculos_10s']:3d} veh/10s  "
                f"{lectura['velocidad_kmh']:5.1f} km/h{marca}"
            )

        with output_file.open("a", encoding="utf-8") as f:
            # JSONL: formato simple para relectura incremental.
            for lectura in batch:
                f.write(json.dumps(lectura, ensure_ascii=False) + "\n")

        # Enviar a Kafka si el productor está disponible.
        # Se filtran los campos internos de simulación antes de publicar.
        if PRODUCE_TO_KAFKA and _producer_traf is not None:
            for lectura in batch:
                try:
                    payload = {k: v for k, v in lectura.items() if k not in CAMPOS_INTERNOS}
                    _producer_traf.send(TOPIC, payload)
                except Exception:
                    pass
            try:
                _producer_traf.flush()
            except Exception:
                pass

        time.sleep(INTERVALO_S)


if __name__ == "__main__":
    main()