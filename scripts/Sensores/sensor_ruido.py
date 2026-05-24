"""
sensor_ruido.py
===============
Sensor sintético de ruido urbano (Sevilla).
Publica en Kafka topic: sensores-ruido
Frecuencia: cada 30 segundos.

El sensor emite una lectura física cruda del intervalo de 30 segundos:
  leq_30s_db  — nivel equivalente continuo de presión sonora (Leq) en dB

La agregación horaria (leq_1h_db) la produce el ETL de Spark Streaming mediante
media energética logarítmica sobre las lecturas de 30 segundos.

Alertas gestionadas por Spark Streaming (no por el sensor):
    leq_30s_db > 65 entre 23:00 y 07:00  →  ruido nocturno excesivo
    leq_30s_db > 65 + temperatura alta    →  clasificación contextual (Cruce 2)
"""

import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuración general del sensor
# ---------------------------------------------------------------------------

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka-broker-1:9092")
TOPIC = "sensores-ruido"
INTERVALO_S = 30
PROB_ANOMALIA = 0.08

# Carpeta de salida local para validar datos sin Kafka y revisar el JSONL.
OUTPUT_DIR = Path(__file__).resolve().parent / "datos_sinteticos" / "ruido"

# Inicializar productor Kafka (kafka-python). Si falla, el sensor sigue en local.
try:
    from kafka import KafkaProducer

    _producer_ruido = KafkaProducer(
        bootstrap_servers=[s.strip() for s in KAFKA_BROKER.split(",")],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    PRODUCE_TO_KAFKA = True
except Exception:
    _producer_ruido = None
    PRODUCE_TO_KAFKA = False

PUNTOS_RUIDO = [
    {"sensor_idx": 1, "zona": "Alameda", "base_db": 64.0, "actividad_nocturna": True},
    {"sensor_idx": 2, "zona": "Triana", "base_db": 59.5, "actividad_nocturna": True},
    {"sensor_idx": 3, "zona": "Centro", "base_db": 61.0, "actividad_nocturna": True},
    {"sensor_idx": 4, "zona": "Nervion", "base_db": 56.5, "actividad_nocturna": False},
    {"sensor_idx": 5, "zona": "Los_Remedios", "base_db": 54.0, "actividad_nocturna": False},
    {"sensor_idx": 6, "zona": "Macarena", "base_db": 57.5, "actividad_nocturna": False},
]

LEQ_ANOMALIA_MIN = 66.0
LEQ_ANOMALIA_MAX = 84.0


def _factor_horario(hora: int, actividad_nocturna: bool) -> float:
    """Modela variación acústica por franja horaria y perfil de zona."""
    if 23 <= hora or hora < 3:
        return random.uniform(1.20, 1.55) if actividad_nocturna else random.uniform(0.85, 1.10)
    if 20 <= hora < 23:
        return random.uniform(1.05, 1.30) if actividad_nocturna else random.uniform(0.95, 1.15)
    if 3 <= hora < 7:
        return random.uniform(0.65, 0.85)
    if 7 <= hora < 16:
        return random.uniform(0.80, 1.00)
    if 16 <= hora < 20:
        return random.uniform(0.95, 1.20)
    return random.uniform(0.85, 1.05)


def _factor_fin_de_semana(dia_semana: int, hora: int) -> float:
    """Aumenta ligeramente el ruido nocturno en viernes y sábado."""
    if dia_semana in (4, 5) and (hora >= 22 or hora < 3):
        return random.uniform(1.10, 1.25)
    return 1.0


# ---------------------------------------------------------------------------
# Generador de lectura
# ---------------------------------------------------------------------------

def generar_lectura(punto: dict) -> dict:
    """Genera una lectura de ruido urbano para un punto de monitorización."""
    # Hora UTC para alinear con el resto de sensores y evitar ambigüedades.
    ahora = datetime.now(tz=timezone.utc)
    hora = ahora.hour
    dia_semana = ahora.weekday()

    factor_horario = _factor_horario(hora, punto["actividad_nocturna"])
    factor_finde = _factor_fin_de_semana(dia_semana, hora)

    leq_30s_db = round(
        punto["base_db"] * factor_horario * factor_finde + random.uniform(-2.5, 2.5),
        1,
    )

    es_anomalia = False
    if random.random() < PROB_ANOMALIA:
        leq_30s_db = round(random.uniform(LEQ_ANOMALIA_MIN, LEQ_ANOMALIA_MAX), 1)
        es_anomalia = True

    leq_30s_db = max(0.0, min(leq_30s_db, 140.0))

    # La lectura incluye un metadato de simulación para depuración local.
    return {
        "id_sensor": f"ruido_{punto['sensor_idx']:03d}",
        "zona": punto["zona"],
        "leq_30s_db": leq_30s_db,
        # Formato uniforme: sin micros y con desplazamiento UTC explícito
        "timestamp": ahora.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00",
        "es_anomalia": es_anomalia,
    }


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

def main() -> None:
    """Bucle infinito: emite snapshots de ruido y los guarda en JSONL."""
    # Se crea la carpeta local aunque el flujo principal sea Kafka.
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_file = OUTPUT_DIR / "lecturas_ruido.jsonl"

    print(f"[RUIDO] Guardando lecturas en {output_file} cada {INTERVALO_S}s ...")

    while True:
        # Cada ciclo incluye una lectura de todos los puntos de ruido.
        batch = []
        for punto in PUNTOS_RUIDO:
            lectura = generar_lectura(punto)
            batch.append(lectura)
            print(
                f"  -> {lectura['zona']:<12} {lectura['leq_30s_db']:5.1f} dB"
                f"{'   RUIDO CRITICO' if lectura['es_anomalia'] else ''}"
            )

        with output_file.open("a", encoding="utf-8") as f:
            # JSONL: formato simple para relectura incremental.
            for lectura in batch:
                f.write(json.dumps(lectura, ensure_ascii=False) + "\n")

        # Enviar a Kafka si el productor está disponible.
        if PRODUCE_TO_KAFKA and _producer_ruido is not None:
            for lectura in batch:
                try:
                    _producer_ruido.send(TOPIC, lectura)
                except Exception:
                    pass
            try:
                _producer_ruido.flush()
            except Exception:
                pass

        time.sleep(INTERVALO_S)


if __name__ == "__main__":
    main()