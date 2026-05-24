"""
sensor_electrico.py
===================
Sensor sintético de consumo eléctrico por barrio (Sevilla).
Publica en Kafka topic: sensores-electrico
Frecuencia: cada 15 segundos.

El sensor emite lecturas físicas instantáneas del analizador de red:
  consumo_kw    — potencia activa en ese instante (kW)
  tension_v     — tensión de la línea (V)
  frecuencia_hz — frecuencia de la red en ese punto (Hz)

Alertas gestionadas por Spark Streaming:
  consumo_kw > 800                → alerta operativa de consumo anormalmente alto
  tension_v < 200 o > 250         → error técnico de sensor (fuera de rango operativo) → /errores/
  consumo_kw elevado + precio_mwh alto (REE)              → impacto económico anómalo (Cruce 4)
  consumo_kw elevado + temperature_2m > 35°C (Open-Meteo) → consumo esperado por calor (Cruce 5)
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
TOPIC         = "sensores-electrico"
INTERVALO_S   = 15
PROB_ANOMALIA = 0.05
PROB_ERROR_TECNICO = 0.03

# Carpeta de salida local para validar datos sin Kafka y revisar el JSONL.
OUTPUT_DIR = Path(__file__).resolve().parent / "datos_sinteticos" / "electrico"

# Inicializar productor Kafka (kafka-python). Si falla, el sensor sigue en local.
try:
    from kafka import KafkaProducer
    _producer_elec = KafkaProducer(
        bootstrap_servers=[s.strip() for s in KAFKA_BROKER.split(",")],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    PRODUCE_TO_KAFKA = True
except Exception:
    _producer_elec = None
    PRODUCE_TO_KAFKA = False

ZONAS = [
    {"sensor_idx": 1, "zona": "Triana",          "tipo_zona": "residencial", "base_kw": 320},
    {"sensor_idx": 2, "zona": "Nervion",          "tipo_zona": "residencial", "base_kw": 340},
    {"sensor_idx": 3, "zona": "Macarena",         "tipo_zona": "residencial", "base_kw": 300},
    {"sensor_idx": 4, "zona": "Centro",           "tipo_zona": "residencial", "base_kw": 360},
    {"sensor_idx": 5, "zona": "Heliopolis",       "tipo_zona": "residencial", "base_kw": 280},
    {"sensor_idx": 6, "zona": "Poligono_Sur",     "tipo_zona": "residencial", "base_kw": 260},
    {"sensor_idx": 7, "zona": "Poligono_Norte",   "tipo_zona": "industrial",  "base_kw": 420},
]

UMBRAL_CONSUMO_ALTO    = 800    # kW  — alerta operativa (sensor funciona; zona consume demasiado)
UMBRAL_TENSION_OP_MIN  = 200    # V   — límite inferior operativo de la red (incluyendo frontera)
UMBRAL_TENSION_OP_MAX  = 250    # V   — límite superior operativo de la red
UMBRAL_TENSION_ERR_MIN = 180    # V   — por debajo: error técnico de sensor → /errores/


def _factor_horario(tipo_zona: str, hora: int) -> float:
    """Ajusta el consumo base según patrón horario y tipo de zona."""
    if tipo_zona == "industrial":
        if 8 <= hora < 18:
            return random.uniform(1.05, 1.20)
        if 0 <= hora < 6:
            return random.uniform(0.80, 0.95)
        return random.uniform(0.90, 1.05)

    # Residencial: pico mañana y noche
    if 8 <= hora < 10 or 20 <= hora < 22:
        return random.uniform(1.18, 1.38)
    if 2 <= hora < 6:
        return random.uniform(0.60, 0.82)
    return random.uniform(0.88, 1.08)


# ---------------------------------------------------------------------------
# Generador de lectura
# ---------------------------------------------------------------------------

def generar_lectura(zona_cfg: dict) -> dict:
    """Genera una lectura eléctrica instantánea para una zona concreta."""
    # UTC homogéneo para correlacionar con meteo/REE y resto de sensores.
    ahora = datetime.now(tz=timezone.utc)
    hora  = ahora.hour

    consumo    = round(zona_cfg["base_kw"] * _factor_horario(zona_cfg["tipo_zona"], hora), 1)
    tension    = round(random.uniform(221.0, 236.0), 1)
    frecuencia = round(random.uniform(49.85, 50.15), 2)

    tipo_anomalia = None
    if random.random() < PROB_ERROR_TECNICO:
        # Error técnico: valores fuera de rango para activar /errores/ en Spark.
        tipo_anomalia = random.choice([
            "consumo_fuera_rango",
            "tension_fuera_rango",
            "frecuencia_fuera_rango",
        ])
        if tipo_anomalia == "consumo_fuera_rango":
            consumo = random.choice([
                round(random.uniform(-120.0, -1.0), 1),
                round(random.uniform(1000.5, 1200.0), 1),
            ])
        elif tipo_anomalia == "tension_fuera_rango":
            tension = random.choice([
                round(random.uniform(150.0, 199.5), 1),
                round(random.uniform(250.5, 270.0), 1),
            ])
        else:
            frecuencia = random.choice([
                round(random.uniform(47.0, 48.9), 2),
                round(random.uniform(51.1, 52.5), 2),
            ])
    elif random.random() < PROB_ANOMALIA:
        if random.random() < 0.5:
            # Tensión baja: la red está en el límite inferior operativo.
            # Spark lo clasifica como alerta operativa, no como error técnico.
            tension       = round(random.uniform(UMBRAL_TENSION_OP_MIN, UMBRAL_TENSION_OP_MAX - 35), 1)
            tipo_anomalia = "tension_baja_operativa"
        else:
            # Consumo anormalmente alto: el sensor funciona; la zona consume por encima de lo esperado.
            consumo       = round(random.uniform(UMBRAL_CONSUMO_ALTO + 10, 980.0), 1)
            tipo_anomalia = "consumo_alto_operativo"

    # La lectura incluye metadatos para depuración y para el pipeline de streaming.
    return {
        "id_sensor":    f"elec_{zona_cfg['sensor_idx']:03d}",
        "zona":         zona_cfg["zona"],
        "tipo_zona":    zona_cfg["tipo_zona"],
        "consumo_kw":   consumo,
        "tension_v":    tension,
        "frecuencia_hz": frecuencia,
        "timestamp":    ahora.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00",
        "es_anomalia":  tipo_anomalia is not None,    # metadato de simulación local
        "tipo_anomalia": tipo_anomalia,               # metadato de simulación local
    }


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

def main() -> None:
    """Bucle infinito: genera un lote por ciclo y lo almacena en disco local."""
    # Se crea la carpeta local aunque el destino final principal sea Kafka.
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_file = OUTPUT_DIR / "lecturas_electrico.jsonl"

    print(f"[ELECTRICO] Guardando lecturas en {output_file} cada {INTERVALO_S}s ...")

    while True:
        # Snapshot del estado eléctrico: una lectura por zona en cada intervalo.
        batch = []
        for zona_cfg in ZONAS:
            lectura = generar_lectura(zona_cfg)
            batch.append(lectura)
            print(
                f"  -> {lectura['zona']:<15} {lectura['consumo_kw']:6.1f} kW  "
                f"{lectura['tension_v']:5.1f} V  {lectura['frecuencia_hz']:5.2f} Hz"
                f"{'   ALERTA OPERATIVA' if lectura['es_anomalia'] else ''}"
            )

        with output_file.open("a", encoding="utf-8") as f:
            # JSONL simplifica carga incremental y depuración manual.
            for lectura in batch:
                f.write(json.dumps(lectura, ensure_ascii=False) + "\n")

        # Enviar a Kafka si el productor está disponible.
        if PRODUCE_TO_KAFKA and _producer_elec is not None:
            for lectura in batch:
                try:
                    _producer_elec.send(TOPIC, lectura)
                except Exception:
                    pass
            try:
                _producer_elec.flush()
            except Exception:
                pass

        time.sleep(INTERVALO_S)


if __name__ == "__main__":
    main()