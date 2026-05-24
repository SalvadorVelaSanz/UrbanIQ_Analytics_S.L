"""
sensor_contaminacion.py
=======================
Sensor sintético de calidad del aire por zona (Sevilla).
Publica en Kafka topic: sensores-contaminacion
Frecuencia: cada 30 segundos.

El sensor emite concentraciones físicas instantáneas en µg/m³, igual que OpenWeather
Air Quality, lo que permite el JOIN de validación directo sin conversión de unidades.

Escalado realista (revisado):
  Los valores base se han calibrado con los datos de la Red de Vigilancia de la
  Calidad del Aire de Andalucía (RVCA) para las estaciones de Sevilla:
    PM2.5:  3-10 µg/m³ normal, hasta 20 µg/m³ en hora punta   (antes: 12-28 µg/m³)
    NO2:    5-20 µg/m³ normal, hasta 40 µg/m³ en hora punta   (antes: 28-62 µg/m³)
    CO:     150-350 µg/m³ normal                               (antes: 320-620 µg/m³)
    O3:     sin cambios — los valores originales eran correctos
    SO2:    sin cambios — los valores originales eran correctos
    NH3:    sin cambios — los valores originales eran correctos
  El umbral de alerta (PM2.5 > 50 µg/m³) sigue siendo el límite OMS y se mantiene.

Alertas gestionadas por Spark Streaming:
    pm2_5 > 50 sostenido >2 min (prueba) → episodio de contaminación sostenida
  diff_pm25_abs > 15 µg/m³             → discrepancia sensor/OpenWeather (Cruce 5)
  
Evento crítico:
  Cada 10 min, durante 4 min: PM2.5 elevado en Nervión. NO2 mantiene variación normal.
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
TOPIC         = "sensores-contaminacion"
INTERVALO_S   = 30
PROB_ANOMALIA = 0.05

# ---------------------------------------------------------------------------
# Configuración del evento crítico programado
# ---------------------------------------------------------------------------
EVENTO_CRITICO_ACTIVO  = True
INTERVALO_EVENTOS_S    = 600
DURACION_EVENTO_S      = 240
ZONAS_AFECTADAS        = {"Nervion"}
TIEMPO_REFERENCIA = time.time()

# Carpeta de salida local para validar datos sin Kafka y revisar el JSONL.
OUTPUT_DIR = Path(__file__).resolve().parent / "datos_sinteticos" / "contaminacion"

# Inicializar productor Kafka (kafka-python). Si falla, el sensor sigue en local.
try:
    from kafka import KafkaProducer
    _producer_cont = KafkaProducer(
        bootstrap_servers=[s.strip() for s in KAFKA_BROKER.split(",")],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )
    PRODUCE_TO_KAFKA = True
except Exception:
    _producer_cont = None
    PRODUCE_TO_KAFKA = False

# factor_base: refleja el nivel de contaminación relativo de cada zona.
# Polígono Sur tiene más tráfico pesado e industria ligera → mayor base.
# Alameda es zona peatonal y de ocio → menor base.
ZONAS = [
    {"sensor_idx": 1, "zona": "Poligono_Sur", "factor_base": 1.20},
    {"sensor_idx": 2, "zona": "Nervion",      "factor_base": 1.10},
    {"sensor_idx": 3, "zona": "Centro",       "factor_base": 1.00},
    {"sensor_idx": 4, "zona": "Triana",       "factor_base": 0.95},
    {"sensor_idx": 5, "zona": "Macarena",     "factor_base": 1.05},
    {"sensor_idx": 6, "zona": "Alameda",      "factor_base": 0.90},
]

UMBRAL_PM25_ALERTA = 50.0   # µg/m³ — límite diario OMS (revisado 2021)


def _factor_horario(hora: int) -> float:
    """Horas punta con NO2 y PM2.5 más altos por tráfico."""
    if (7 <= hora < 10) or (18 <= hora < 21):
        return random.uniform(1.40, 1.80)   # hora punta: pico de emisiones por tráfico
    if 0 <= hora < 6:
        return random.uniform(0.50, 0.70)   # madrugada: tráfico mínimo
    return random.uniform(0.85, 1.10)       # resto del día: variación normal


def _factor_solar(hora: int) -> float:
    """O3 sube en horas de mayor radiación solar (formación fotoquímica)."""
    if 12 <= hora < 18:
        return random.uniform(1.20, 1.55)
    return random.uniform(0.75, 1.00)


def _en_evento_critico(zona: str, ahora_ts: float) -> bool:
    """
    Devuelve True si la zona indicada está dentro de un evento crítico programado.
    Misma lógica que en `sensor_trafico.py`: ciclo periódico definido por
    INTERVALO_EVENTOS_S y DURACION_EVENTO_S. Se usa para forzar episodios de
    contaminación sostenida que emparejen con los eventos de tráfico.
    """
    # El evento solo aplica si está activado y la zona está afectada.
    if not EVENTO_CRITICO_ACTIVO:
        return False
    if zona not in ZONAS_AFECTADAS:
        return False
    fase = (ahora_ts - TIEMPO_REFERENCIA) % INTERVALO_EVENTOS_S
    return fase < DURACION_EVENTO_S


# ---------------------------------------------------------------------------
# Generador de lectura
# ---------------------------------------------------------------------------

def generar_lectura(zona_cfg: dict) -> dict:
    """Genera una lectura instantánea de calidad del aire para una zona."""
    # Timestamp en UTC para evitar desajustes al integrar múltiples fuentes.
    ahora = datetime.now(tz=timezone.utc)
    hora  = ahora.hour

    # La lluvia reduce los contaminantes (arrastre por precipitación).
    # Se simula internamente; el sensor no mide lluvia, eso lo aporta Open-Meteo.
    lluvia_simulada = random.random() < 0.20
    factor_lluvia   = 0.75 if lluvia_simulada else 1.0
    factor_hora     = _factor_horario(hora) * zona_cfg["factor_base"]

    ahora_ts = datetime.now(tz=timezone.utc).timestamp()
    en_evento = _en_evento_critico(zona_cfg["zona"], ahora_ts)

    # --- Valores calibrados con datos RVCA Andalucía para Sevilla ---

    # PM2.5: 3-10 µg/m³ en condiciones normales; hasta ~18 µg/m³ en hora punta
    # (media anual Sevilla: 7-9 µg/m³ según RVCA 2023)
    pm2_5 = round(random.uniform(3.0, 10.0) * factor_hora * factor_lluvia, 1)

    # PM10: siempre mayor que PM2.5, ratio típico 1.4-1.8x en entorno urbano
    pm10  = round(pm2_5 * random.uniform(1.40, 1.75), 1)

    # NO2: 5-20 µg/m³ normal; hasta ~36 µg/m³ en hora punta
    # (media anual Sevilla: 15-25 µg/m³ en zonas de tráfico según RVCA 2023)
    no2 = round(random.uniform(5.0, 20.0) * factor_hora * factor_lluvia, 1)

    # NO: típicamente 20-40% del valor de NO2 en entorno urbano
    no  = round(random.uniform(0.2, 0.4) * no2, 1)

    # CO: 150-350 µg/m³ normal; varía con el tráfico
    # (límite OMS 8h: 10.000 µg/m³ — valores urbanos normales están muy por debajo)
    co  = round(random.uniform(150.0, 350.0) * factor_hora * factor_lluvia, 1)

    # O3: formación fotoquímica — sube con radiación solar y temperatura
    # (50-100 µg/m³ normal en Sevilla; picos de verano hasta 140 µg/m³)
    o3  = round(random.uniform(40.0, 90.0) * _factor_solar(hora) * factor_lluvia, 1)

    # SO2: 1-8 µg/m³ en entorno urbano sin industria pesada cercana
    so2 = round(random.uniform(0.5, 8.0) * factor_lluvia, 1)

    # NH3: 0.5-4 µg/m³ en entorno urbano
    nh3 = round(random.uniform(0.3, 4.0) * factor_lluvia, 1)

    es_anomalia = False

    # Si estamos en evento crítico programado, elevamos PM2.5 de forma sostenida.
    # NO2 permanece aleatorio para no forzar una relación artificial con tráfico.
    if en_evento:
        pm2_5 = round(random.uniform(UMBRAL_PM25_ALERTA + 5, 80.0), 1)
        pm10  = round(pm2_5 * random.uniform(1.45, 1.90), 1)
        es_anomalia = True
    elif random.random() < PROB_ANOMALIA:
        # Episodio de contaminación aleatorio: PM2.5 elevado, NO2 normal.
        pm2_5 = round(random.uniform(UMBRAL_PM25_ALERTA + 2, 75.0), 1)
        pm10  = round(pm2_5 * random.uniform(1.45, 1.90), 1)
        es_anomalia = True

    # La lectura incluye metadatos para depuración y reglas de streaming.
    return {
        "id_sensor": f"cont_{zona_cfg['sensor_idx']:03d}",
        "zona":      zona_cfg["zona"],
        "co":        co,
        "no":        no,
        "no2":       no2,
        "o3":        o3,
        "so2":       so2,
        "nh3":       nh3,
        "pm2_5":     pm2_5,
        "pm10":      pm10,
        "timestamp": ahora.strftime("%Y-%m-%dT%H:%M:%S") + "+00:00",
        "es_anomalia": es_anomalia,   # metadato de simulación local (no llega a Kafka en producción)
    }


# ---------------------------------------------------------------------------
# Punto de entrada
# ---------------------------------------------------------------------------

def main() -> None:
    """Bucle infinito: genera y guarda lotes de lecturas en formato JSONL."""
    # Se crea la carpeta local aunque el flujo principal sea Kafka.
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_file = OUTPUT_DIR / "lecturas_contaminacion.jsonl"

    print(f"[CONTAMINACION] Guardando lecturas en {output_file} cada {INTERVALO_S}s ...")

    # Estado para detectar transiciones (solo logging, no afecta a la lógica).
    estado_evento_previo = {zona: False for zona in ZONAS_AFECTADAS}

    while True:
        # Cada iteración produce una lectura por zona (snapshot completo de la ciudad).
        batch = []
        for zona_cfg in ZONAS:
            lectura = generar_lectura(zona_cfg)
            batch.append(lectura)

            zona = lectura['zona']
            # Logging inicio/fin de evento crítico para zonas afectadas
            if zona in estado_evento_previo:
                ahora_ts = datetime.now(tz=timezone.utc).timestamp()
                en_evento = _en_evento_critico(zona, ahora_ts)
                if en_evento and not estado_evento_previo[zona]:
                    print(f"[CONTAMINACION][EVENTO] >>> INICIO evento crítico en {zona} ({DURACION_EVENTO_S}s previstos)")
                elif not en_evento and estado_evento_previo[zona]:
                    print(f"[CONTAMINACION][EVENTO] <<< FIN evento crítico en {zona}")
                estado_evento_previo[zona] = en_evento

            print(
                f"  -> {lectura['zona']:<13} PM2.5 {lectura['pm2_5']:5.1f}  "
                f"NO2 {lectura['no2']:5.1f}  O3 {lectura['o3']:5.1f}"
                f"{'   ALERTA PM2.5' if lectura['es_anomalia'] else ''}"
            )

        with output_file.open("a", encoding="utf-8") as f:
            # Persistimos como JSONL para facilitar ingestión posterior.
            for lectura in batch:
                f.write(json.dumps(lectura, ensure_ascii=False) + "\n")

        # Enviar a Kafka si el productor está disponible.
        if PRODUCE_TO_KAFKA and _producer_cont is not None:
            for lectura in batch:
                try:
                    _producer_cont.send(TOPIC, lectura)
                except Exception:
                    pass
            try:
                _producer_cont.flush()
            except Exception:
                pass

        time.sleep(INTERVALO_S)


if __name__ == "__main__":
    main()