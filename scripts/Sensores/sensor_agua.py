"""
sensor_agua.py
==============
Sensor sintético de presión y caudal en la red de agua (Sevilla).
Publica en Kafka topic: sensores-agua
Frecuencia: cada 20 segundos.

El sensor emite lecturas físicas instantáneas:
  presion_bar   — presión de la red en el nodo en el momento del disparo
  caudal_lts_s  — caudal instantáneo en litros/segundo (no acumulado del intervalo)
  ph            — nivel de acidez del agua en ese punto

Alertas gestionadas por Spark Streaming (Cruce 6):
  presion_bar < 1.5 + caudal_lts_s > 200              → fuga/rotura confirmada por dos métricas
  presion_bar < 1.5 + temperature_2m > 35°C + caudal normal → caída esperada por calor
  ph < 6.5 o ph > 8.5                                  → alerta sanitaria de calidad del agua
  ph < 0 o ph > 14                                     → error técnico de sensor → /errores/
"""

import json
import random
import time
import os
from pathlib import Path
from datetime import datetime, timezone

# ---------------------------------------------------------------------------
# Configuración general del sensor
# ---------------------------------------------------------------------------

KAFKA_BROKER  = os.environ.get("KAFKA_BROKER", "kafka-broker-1:9092")
TOPIC         = "sensores-agua"
INTERVALO_S   = 20
PROB_ANOMALIA = 0.07
PROB_ERROR_TECNICO = 0.03

# Carpeta de salida local para validar datos sin Kafka y revisar el JSONL.
OUTPUT_DIR = Path(__file__).resolve().parent / "datos_sinteticos" / "agua"

# Inicializar productor Kafka (kafka-python). Si falla, el sensor sigue en local.
try:
    from kafka import KafkaProducer
    _producer_agua = KafkaProducer(
        bootstrap_servers=[s.strip() for s in KAFKA_BROKER.split(",")],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    PRODUCE_TO_KAFKA = True
except Exception:
    _producer_agua = None
    PRODUCE_TO_KAFKA = False

# Tramos de la red de distribución de agua de Sevilla que se simulan.
NODOS = [
    {"sensor_idx": 1, "zona": "Triana",        "tramo_id": "AGU-01", "presion_base": 3.8, "caudal_base": 65,  "ph_base": 7.2},
    {"sensor_idx": 2, "zona": "Nervion",        "tramo_id": "AGU-02", "presion_base": 3.5, "caudal_base": 80,  "ph_base": 7.3},
    {"sensor_idx": 3, "zona": "Macarena",       "tramo_id": "AGU-03", "presion_base": 3.2, "caudal_base": 55,  "ph_base": 7.1},
    {"sensor_idx": 4, "zona": "Los_Remedios",   "tramo_id": "AGU-04", "presion_base": 4.0, "caudal_base": 70,  "ph_base": 7.4},
    {"sensor_idx": 5, "zona": "Heliopolis",     "tramo_id": "AGU-05", "presion_base": 3.6, "caudal_base": 45,  "ph_base": 7.0},
    {"sensor_idx": 6, "zona": "Centro",         "tramo_id": "AGU-06", "presion_base": 3.3, "caudal_base": 60,  "ph_base": 7.2},
    {"sensor_idx": 7, "zona": "Poligono_Norte", "tramo_id": "AGU-07", "presion_base": 4.2, "caudal_base": 110, "ph_base": 7.3},
    {"sensor_idx": 8, "zona": "Macarena",       "tramo_id": "AGU-08", "presion_base": 3.5, "caudal_base": 58,  "ph_base": 7.1},
]

UMBRAL_PRESION_FUGA = 1.5     # bar   — por debajo, posible rotura o caída por calor
UMBRAL_CAUDAL_FUGA  = 200.0   # l/s   — combinado con presión baja confirma fuga activa
UMBRAL_PH_MIN       = 6.5
UMBRAL_PH_MAX       = 8.5


# ---------------------------------------------------------------------------
# Generador de lectura
# ---------------------------------------------------------------------------

def generar_lectura(nodo: dict) -> dict:
    """Genera una lectura instantánea del nodo con patrón normal o anómalo."""
    # Se usa UTC para alinear todos los sensores y facilitar joins temporales en Spark.
    ahora = datetime.now(tz=timezone.utc)

    if random.random() < PROB_ERROR_TECNICO:
        # Error técnico: valores físicamente inválidos para que Spark lo mande a /errores/.
        presion = round(random.uniform(0.4, UMBRAL_PRESION_FUGA - 0.05), 2)
        if random.random() < 0.5:
            caudal = round(random.uniform(-20.0, -0.5), 1)
        else:
            caudal = round(random.uniform(500.5, 700.0), 1)
        if random.random() < 0.5:
            ph = round(random.uniform(-2.0, -0.1), 2)
        else:
            ph = round(random.uniform(14.1, 16.0), 2)
        es_anomalia = True
    elif random.random() < PROB_ANOMALIA:
        # Anomalía: fuga/rotura con presión baja y caudal alto al mismo tiempo.
        # Esta combinación es la que Spark usa en el Cruce 7 para confirmar fuga activa.
        presion = round(random.uniform(0.4, UMBRAL_PRESION_FUGA - 0.05), 2)
        caudal  = round(random.uniform(UMBRAL_CAUDAL_FUGA + 5, 280.0), 1)
        # El pH también puede desviarse en una rotura (contaminación de red)
        if random.random() < 0.4:
            ph = round(random.uniform(5.5, UMBRAL_PH_MIN - 0.05), 2)
        else:
            ph = round(nodo["ph_base"] * random.uniform(0.97, 1.03), 2)
        es_anomalia = True
    else:
        # Normal: ruido ±15% sobre la base del nodo
        presion = round(nodo["presion_base"] * random.uniform(0.85, 1.15), 2)
        caudal  = round(nodo["caudal_base"]  * random.uniform(0.85, 1.15), 1)
        ph      = round(nodo["ph_base"] * random.uniform(0.97, 1.03), 2)
        es_anomalia = False

    # La lectura incluye metadatos para depuración y reglas de streaming.
    return {
        "id_sensor":   f"agua_{nodo['sensor_idx']:03d}",
        "zona":        nodo["zona"],
        "presion_bar": presion,
        "caudal_lts_s": caudal,
        "ph":          ph,
        "timestamp":   ahora.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00",
        "es_anomalia": es_anomalia,   # metadato de simulación local (no llega a Kafka en producción)
    }


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

def main():
    """Bucle infinito: genera un lote (1 lectura por nodo) y lo persiste en JSONL."""
    # Se crea la carpeta local aunque luego se publique también en Kafka.
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_file = OUTPUT_DIR / "lecturas_agua.jsonl"

    print(f"[AGUA] Guardando lecturas en {output_file} cada {INTERVALO_S}s ...")

    while True:
        # Un lote equivale a una "foto" de toda la red en el instante actual.
        batch = []
        for nodo in NODOS:
            lectura = generar_lectura(nodo)
            batch.append(lectura)
            # Marcador local legible en consola; en producción la alerta real la decide Spark.
            fuga = lectura["presion_bar"] < UMBRAL_PRESION_FUGA and lectura["caudal_lts_s"] > UMBRAL_CAUDAL_FUGA
            print(
                f"  -> {lectura['zona']:<15} {lectura['presion_bar']:.2f} bar  "
                f"{lectura['caudal_lts_s']:6.1f} l/s  pH {lectura['ph']:.2f}"
                f"{'   FUGA/ROTURA' if fuga else ''}"
            )

        with output_file.open("a", encoding="utf-8") as f:
            # Formato JSONL: 1 lectura por línea, fácil de consumir en batch/streaming.
            for lectura in batch:
                f.write(json.dumps(lectura, ensure_ascii=False) + "\n")

        # Enviar a Kafka si el productor está disponible.
        if PRODUCE_TO_KAFKA and _producer_agua is not None:
            for lectura in batch:
                try:
                    _producer_agua.send(TOPIC, lectura)
                except Exception:
                    pass
            try:
                _producer_agua.flush()
            except Exception:
                pass

        time.sleep(INTERVALO_S)


if __name__ == "__main__":
    main()