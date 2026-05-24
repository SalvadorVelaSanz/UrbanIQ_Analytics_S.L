# ETL — Procesos Históricos Spark
## UrbanIQ Analytics S.L. — Plataforma de Datos de Sevilla

> Este documento describe la cadena técnica completa de los 7 procesos batch históricos:
> qué emite el sensor, cómo lo transforma Spark Streaming, qué campos llegan a HDFS y
> qué operación matemática exacta aplica cada proceso histórico.
>
> El Business Intelligence (conocimiento y decisiones) que producen estos procesos se
> documenta en *BI — Dashboards de Grafana*, en la sección "Histórico batch" de cada
> dashboard.

---

## Arquitectura del pipeline — visión de conjunto

El dato recorre cuatro etapas antes de convertirse en Business Intelligence:

```
SENSOR (Python)
   │  emite JSON crudo cada 10-30s a Kafka
   ▼
KAFKA (topic por tipo de sensor)
   │  buffer distribuido tolerante a fallos
   ▼
SPARK STREAMING (streaming_sensores_2min.py / streaming_sensores.py)
   │  Fase 1: Validación   → descarta errores técnicos, escribe /errores/ en HDFS
   │  Fase 2: Derivación   → calcula métricas derivadas (solo tráfico)
   │  Fase 3a: Anomalías sostenidas → alertas a Elasticsearch
   │  Fase 3b: Alertas inmediatas  → alertas a Elasticsearch
   │  Fase 3c: Cruces API          → conocimiento enriquecido a Elasticsearch
   │  Fase 3d: Agregación ventana  → escribe /procesado/sensores/ en HDFS
   ▼
HDFS /procesado/sensores/{trafico,electrico,agua,contaminacion,ruido}/
   │  un registro agregado por zona y ventana (1h en producción)
   ▼
PROCESOS HISTÓRICOS BATCH (proceso1...proceso7.py)
   │  groupBy + agg sobre los agregados horarios
   ▼
HDFS /resultados/procesoN_*/  +  Elasticsearch historico-proceso-0N-*
   │
   ▼
GRAFANA (dashboards históricos)
```

Los procesos históricos **no leen mensajes individuales de sensor**. Leen los agregados
que Spark Streaming ha escrito en HDFS. Cada fila que llega a un proceso histórico
representa **una ventana de tiempo cerrada** (1 hora en producción) para una zona.

---

## Proceso 1 — Consumo eléctrico por zona y mes

### Sensor: `sensor_electrico.py`

**Topic Kafka:** `sensores-electrico` | **Frecuencia:** cada 15 segundos

El sensor emite una lectura instantánea del analizador de red de cada barrio:

```json
{
  "id_sensor":     "elec_002",
  "zona":          "Nervion",
  "tipo_zona":     "residencial",
  "consumo_kw":    342.7,
  "tension_v":     228.4,
  "frecuencia_hz": 50.01,
  "timestamp":     "2026-03-14T09:00:12+00:00"
}
```

- **`consumo_kw`**: potencia activa en ese instante (kW). En zona residencial la base es
  280–360 kW, modulada por `_factor_horario()`: ×1.18–1.38 en horas punta (8-10h, 20-22h),
  ×0.60–0.82 en madrugada (2-6h). En zona industrial (Polígono Norte, base 420 kW), el
  pico es en horario laboral (8-18h, ×1.05–1.20).
- **`tension_v`**: tensión de la línea en V. Rango normal 221–236 V. Por debajo de 200 V
  o por encima de 250 V → error técnico de sensor.
- **`frecuencia_hz`**: frecuencia de la red. Rango normal 49.85–50.15 Hz.

### Spark Streaming — Fase 1: Validación

```python
df_electrico_errores = df_electrico_raw.filter(
    (col("consumo_kw") < 0)   | (col("consumo_kw") > 1000) |
    (col("tension_v")  < 200) | (col("tension_v")  > 250)  |
    (col("frecuencia_hz") < 49.0) | (col("frecuencia_hz") > 51.0)
)  # → HDFS /errores/electrico/ + ES alertas-sensores

df_electrico_valido = df_electrico_raw.filter(...)  # inverso del anterior
```

Los mensajes clasificados como **errores técnicos de sensor** (consumo fuera del rango
operativo, tensión fuera del margen de la red, frecuencia fuera de tolerancia) se separan a
`/errores/electrico/` y se indexan en Elasticsearch como `error_tecnico_electrico`. Son valores
físicamente posibles pero que indican un dispositivo defectuoso — a diferencia de los
**valores físicamente imposibles** (velocidad negativa, concentración negativa de contaminante)
que Spark descarta silenciosamente sin registrar en ningún sitio. El resto entra en el pipeline válido.

### Spark Streaming — Fase 3d: Agregación horaria → HDFS

```python
df_electrico_hora = (
    df_electrico_valido
    .withWatermark("timestamp", "2 minutes")   # producción: 1 hora
    .groupBy(window("timestamp", "2 minutes"), "zona")
    .agg(
        avg("consumo_kw").alias("consumo_medio_kw"),
        spark_max("consumo_kw").alias("consumo_max_kw"),
        avg("tension_v").alias("tension_media_v"),
    )
    .withColumn("hora_local", col("window.start"))
)
# → HDFS /procesado/sensores/electrico/
```

De los ~240 mensajes que llegan cada hora por zona (15s de intervalo × 7 zonas), el streaming
los agrega en **un único registro por zona y ventana**, reduciendo el volumen de datos en HDFS
en un factor ~240. Este es el registro que lee el Proceso 1.

| Campo en HDFS | Cómo se calcula | Qué significa |
|---|---|---|
| `hora_local` | `window.start` — inicio de la ventana | El "cuándo" del registro |
| `zona` | clave de agrupación | El "dónde" del registro |
| `consumo_medio_kw` | `AVG(consumo_kw)` sobre los ~240 mensajes de la ventana | Potencia media demandada durante esa hora |
| `consumo_max_kw` | `MAX(consumo_kw)` sobre los ~240 mensajes de la ventana | Pico de potencia en esa hora |
| `tension_media_v` | `AVG(tension_v)` — monitoreo de calidad de red | Tensión media de la línea durante esa hora |

### Proceso 1 batch — Agregación mensual

```python
df.filter(F.col("hora_local").isNotNull())
  .withColumn("mes", F.date_trunc("month", F.col("hora_local")))
  .groupBy("mes", "zona")
  .agg(
      F.sum("consumo_medio_kw").alias("consumo_total_kwh"),
      F.avg("consumo_medio_kw").alias("consumo_medio_kw"),
      F.max("consumo_max_kw").alias("consumo_max_kw"),
      F.count("*").alias("muestras"),
  )
```

**`consumo_total_kwh = SUM(consumo_medio_kw)`**

Cada fila de HDFS representa exactamente 1 hora. Potencia media (kW) × 1 hora = energía (kWh).
Sumar los `consumo_medio_kw` de todas las horas del mes da el consumo energético total mensual
en kWh. Si una zona tiene 720 horas en marzo y consume de media 340 kW/hora:
`720 × 340 = 244.800 kWh`.

**`consumo_medio_kw = AVG(consumo_medio_kw)`**

Media aritmética de las potencias medias horarias del mes. Representa la demanda típica de
la zona. Si esta cifra sube mes a mes sin causa urbanística explicable (nueva construcción,
eventos), activa una investigación.

**`consumo_max_kw = MAX(consumo_max_kw)`**

El `MAX` del proceso histórico toma el mayor de los picos horarios del mes: el pico absoluto
mensual. Como `consumo_max_kw` en HDFS ya es el `MAX` de ~240 lecturas de 15 segundos, esta
operación extrae el peor momento de la hora peor del mes. Es el valor que dimensiona la
infraestructura eléctrica necesaria.

**`muestras = COUNT(*)`**

Número de registros horarios válidos del mes. Un mes completo con sensor activo debería
tener ~720 muestras. Un valor significativamente menor señala horas sin dato (sensor apagado,
fallo de ingesta, Spark Streaming caído).

> **Aviso de modo demo:** la igualdad "potencia media (kW) × 1 hora = energía (kWh)"
> solo se sostiene cuando cada fila de `/procesado/sensores/electrico/` representa
> exactamente 1 hora — el comportamiento del `streaming_sensores.py` de producción.
> Si los datos se han generado con `streaming_sensores_2min.py` (ventana de 2 minutos
> por fila), `consumo_total_kwh = SUM(consumo_medio_kw)` resulta **30× inflado** respecto
> al kWh real porque suma 30 valores horarios falsos por cada hora simulada. No usar
> el Proceso 1 sobre datos del streaming 2min para validar magnitudes absolutas; la
> media (`consumo_medio_kw`) y el máximo (`consumo_max_kw`) siguen siendo válidos
> porque son escala-invariantes.



---

## Proceso 2 — Ranking de zonas más congestionadas por franja horaria

### Sensor: `sensor_trafico.py`

**Topic Kafka:** `sensores-trafico` | **Frecuencia:** cada 10 segundos

El sensor emite una lectura física cruda del intervalo de 10 segundos en cada intersección:

```json
{
  "id_sensor":    "traf_001",
  "zona":         "Nervion",
  "interseccion": "Av_Kansas_City_C_Luis_Montoto",
  "vehiculos_10s": 34,
  "velocidad_kmh": 38.2,
  "timestamp":    "2026-03-14T09:00:10+00:00"
}
```

- **`vehiculos_10s`**: vehículos detectados en los últimos 10 segundos. Cada intersección tiene
  una base (`vehiculos_base`) de 24–38 vehículos/10s, modulada por `_factor_horario()`: ×1.35–1.60
  en hora punta (8-10h, 17-20h), ×0.45–0.70 de madrugada.
- **`velocidad_kmh`**: velocidad media de los vehículos en ese intervalo (km/h). Se calcula
  internamente como `max(4.0, 58.0 - vehiculos × ruido)`. A mayor volumen de tráfico, menor
  velocidad. En un evento crítico programado (zona Nervión cada 10 min durante 4 min), la
  velocidad se fuerza a 1.0–2.0 km/h para provocar congestión sostenida > 95%.

**Nota:** los campos `es_anomalia` y `en_evento_critico` son metadatos internos de simulación
y se filtran antes de publicar a Kafka.

### Spark Streaming — Fase 1: Validación

```python
df_trafico_valido = df_trafico_raw.filter(
    (col("vehiculos_10s") >= 0) & (col("velocidad_kmh") >= 0)
)
```

Se descartan lecturas con valores físicamente imposibles: velocidad negativa o conteo de
vehículos negativo. Estos se descartan silenciosamente sin registrar en `/errores/` porque no
aportan información diagnóstica — ningún sensor real puede producirlos salvo fallo catastrófico
de hardware. El tráfico no tiene categoría de "error técnico de sensor" porque sus únicos
valores inválidos son los físicamente imposibles; no hay rango operativo que genere un error
técnico registrable.

### Spark Streaming — Fase 2: Derivación de métricas de tráfico

Esta fase es exclusiva del sensor de tráfico. Las métricas operacionales no existen en el
mensaje del sensor; las construye Spark sobre una ventana de 60 segundos (6 lecturas):

```python
df_trafico_derivado = (
    df_trafico_valido
    .withWatermark("timestamp", "2 minutes")
    .groupBy(window("timestamp", "60 seconds", "10 seconds"), "id_sensor", "zona", "interseccion")
    .agg(
        spark_sum("vehiculos_10s").alias("vehiculos_min"),
        avg("velocidad_kmh").alias("velocidad_media_kmh")
    )
    .withColumn(
        "congestion_pct",
        (lit(1) - col("velocidad_media_kmh") / lit(50.0)) * lit(100)
    )
    .filter(col("congestion_pct").between(0, 100))
)
```

**`vehiculos_min = SUM(vehiculos_10s)`** sobre 6 lecturas (60s): total de vehículos en 1 minuto.

**`velocidad_media_kmh = AVG(velocidad_kmh)`** sobre 6 lecturas: velocidad representativa del minuto.

**`congestion_pct = (1 - velocidad_media_kmh / 50.0) × 100`**

Esta es la fórmula clave del sistema de tráfico. 50 km/h es la velocidad libre de referencia
(límite urbano estándar en Sevilla). A 50 km/h → congestión = 0%. A 25 km/h → congestión = 50%.
A 2 km/h → congestión = 96%. A 0 km/h → congestión = 100%.

Es también el umbral del evento crítico: para disparar `congestion_critica_sostenida` (>95%)
se necesita velocidad < 2.5 km/h, lo que justifica que el sensor inyecte 1.0–2.0 km/h durante
el evento programado.

### Spark Streaming — Fase 3d: Agregación horaria → HDFS

```python
df_trafico_hora = (
    df_trafico_valido
    .withWatermark("timestamp", "2 minutes")
    .groupBy(window("timestamp", "2 minutes"), "zona")
    .agg(
        avg("velocidad_kmh").alias("velocidad_media_hora"),
        spark_sum("vehiculos_10s").alias("vehiculos_hora")
    )
    .withColumn(
        "congestion_media_hora",
        (lit(1) - col("velocidad_media_hora") / lit(50.0)) * lit(100)
    )
    .withColumn("hora_local", col("window.start"))
)
# → HDFS /procesado/sensores/trafico/
```

| Campo en HDFS | Cómo se calcula | Qué significa |
|---|---|---|
| `hora_local` | `window.start` | Inicio de la ventana horaria |
| `zona` | clave de agrupación | Barrio de Sevilla |
| `velocidad_media_hora` | `AVG(velocidad_kmh)` de todos los mensajes de la ventana | Velocidad media de circulación durante esa hora |
| `vehiculos_hora` | `SUM(vehiculos_10s)` de todos los mensajes de la ventana | Total de vehículos detectados en esa hora en esa zona |
| `congestion_media_hora` | `(1 - velocidad_media_hora / 50) × 100` | Porcentaje de congestión medio de esa hora (0–100%) |

### Proceso 2 batch — Ranking semanal por franja

```python
base = (
    df.filter(F.col("hora_local").isNotNull())
    .withColumn("semana_inicio", F.date_trunc("week", F.col("hora_local")))
    .withColumn("franja_horaria", F.concat(F.lpad(F.hour("hora_local").cast("string"), 2, "0"), F.lit(":00")))
    .groupBy("semana_inicio", "franja_horaria", "zona")
    .agg(
        F.avg("congestion_media_hora").alias("congestion_media"),
        F.avg("velocidad_media_hora").alias("velocidad_media"),
        F.sum("vehiculos_hora").alias("vehiculos_franja_semana"),
        F.count("*").alias("muestras"),
    )
)
ventana = Window.partitionBy("semana_inicio", "franja_horaria").orderBy(
    F.col("congestion_media").desc(), F.col("velocidad_media").asc()
)
resultado = base.withColumn("puesto", F.dense_rank().over(ventana)).filter(F.col("puesto") <= 10)
```

**`semana_inicio = date_trunc("week", hora_local)`**: trunca al lunes de la semana. Todas
las horas de la misma semana comparten clave.

**`franja_horaria = LPAD(HOUR(hora_local), 2, "0") || ":00"`**: extrae la hora del día y la
formatea como `"09:00"`. Agrupa las mismas horas de todos los días de la semana bajo una
única franja, obteniendo el patrón semanal independientemente del día concreto.

**`congestion_media = AVG(congestion_media_hora)`**: media de los porcentajes de congestión
de todos los días de la semana en esa franja y zona. Si la franja `09:00` de Nervión tiene
[72%, 68%, 75%, 71%, 80%, 45%, 40%] (lunes a domingo), `congestion_media = 64.4%`. Suaviza
los días atípicos y da el patrón típico de esa franja.

**`velocidad_media = AVG(velocidad_media_hora)`**: complementa a `congestion_media`. Una
congestión del 65% con velocidad de 18 km/h es tráfico real. Con velocidad de 45 km/h indica
alta densidad pero flujo aceptable. La combinación da el diagnóstico real.

**`dense_rank()`**: ranking dentro de cada partición (semana + franja). Si dos zonas empatan
en el puesto 3, ambas reciben `puesto = 3` y la siguiente recibe `puesto = 4` (sin huecos).
Correcto para no excluir zonas igualmente congestionadas.



---

## Proceso 3 — Días con más del 70 % de energía renovable

### Fuente: API de Red Eléctrica de España (REE)

**No es un sensor IoT.** La API de REE proporciona el balance eléctrico nacional con
granularidad horaria. Un script Python de ingesta lo descarga, el ETL batch de Spark lo
limpia y normaliza, y escribe en HDFS `/procesado/apis/ree/balance/` un registro por hora
y tipo de tecnología energética:

```json
{
  "hora_local": "2026-03-14T09:00:00",
  "tipo_grupo": "Renovable",
  "valor_mwh":  42850.3
}
```

- **`tipo_grupo`**: clasificación del grupo de balance de REE. Los valores que toma en la
  práctica son `"Renovable"` (que incluye solar fotovoltaica, eólica, hidráulica, biomasa) y
  `"No-Renovable"` (que incluye ciclos combinados, carbón, **y la nuclear como subgrupo**;
  Nuclear no aparece como `tipo_grupo` propio porque en la estructura del JSON de REE va
  anidada dentro de `No-Renovable`, no como grupo de primer nivel). El endpoint puede
  devolver también filas con `tipo_grupo` distintos a estos dos (demanda, saldos de
  intercambio), por lo que el Proceso 3 filtra explícitamente a los dos grupos de generación
  para el denominador.
- **`valor_mwh`**: MWh generados (o, en otros grupos, demandados/intercambiados) en esa
  hora en toda la red nacional.

### Proceso 3 batch — Cálculo en dos fases

**Fase 1 — Porcentaje renovable diario**

```python
diario = (
    df.filter(F.col("hora_local").isNotNull())
    .withColumn("dia", F.date_trunc("day", F.col("hora_local")))
    .groupBy("dia")
    .agg(
        F.sum(F.when(F.col("tipo_grupo") == "Renovable", F.col("valor_mwh")).otherwise(F.lit(0.0))).alias("mwh_renovable"),
        F.sum(F.when(F.col("tipo_grupo").isin("Renovable", "No-Renovable"), F.col("valor_mwh")).otherwise(F.lit(0.0))).alias("demanda_total_mwh"),
    )
    .withColumn(
        "porcentaje_renovable",
        F.when(F.col("demanda_total_mwh") > 0, F.col("mwh_renovable") / F.col("demanda_total_mwh")).otherwise(F.lit(None))
    )
)
```

**`mwh_renovable = SUM(valor_mwh) WHERE tipo_grupo = "Renovable"`**: suma condicional —
suma `valor_mwh` solo para filas `"Renovable"`, suma 0 para el resto. Total de MWh de
origen renovable generados ese día en toda la red.

**`demanda_total_mwh = SUM(valor_mwh) WHERE tipo_grupo IN ("Renovable", "No-Renovable")`**:
suma de los MWh de generación del día. El filtro a esos dos grupos es importante: el
endpoint `balance-electrico` de REE incluye también filas con `tipo_grupo` distintos
(`"Demanda en b.c."`, `"Saldo Intercambios"`, etc.) que no son generación y que
contaminarían el denominador. Restringiendo el sumatorio a los dos grupos de generación
neta, el cociente representa correctamente la fracción renovable del mix.

**`porcentaje_renovable = mwh_renovable / demanda_total_mwh`**: cociente entre energía
renovable y generación total. Resultado entre 0 y 1 (0% a 100%). La guardia `WHEN demanda > 0`
evita la división por cero en días sin dato. Ejemplo: 560.000 MWh renovables de 800.000 MWh
totales → `560.000 / 800.000 = 0.70` (exactamente el umbral del 70%).

**Fase 2 — Agregación mensual**

```python
resultado = (
    diario.withColumn("mes", F.date_trunc("month", F.col("dia")))
    .groupBy("mes")
    .agg(
        F.sum(F.when(F.col("porcentaje_renovable") > 0.70, F.lit(1)).otherwise(F.lit(0))).cast("int").alias("dias_renovables_gt70"),
        F.avg(F.col("porcentaje_renovable")).alias("porcentaje_medio_renovable"),
        F.sum(F.col("demanda_total_mwh")).alias("demanda_total_mwh"),
        F.count("*").alias("dias_analizados"),
    )
)
```

**`dias_renovables_gt70 = SUM(1 IF porcentaje_renovable > 0.70 ELSE 0)`**: contador de
días "verdes" del mes. El umbral 70% es el indicador estándar de descarbonización eléctrica
usado en los informes de sostenibilidad de REE y la Comisión Europea.

**`porcentaje_medio_renovable = AVG(porcentaje_renovable)`**: media de los porcentajes
diarios. Da el mismo peso a cada día independientemente de su demanda total. Un domingo
soleado con poca demanda y mucho solar cuenta igual que un lunes laborable con alta demanda.


---

## Proceso 4 — Anomalías técnicas de sensores por día

### Fuente: `/errores/` en HDFS (escrito por Spark Streaming)

La carpeta `/errores/` no la generan los sensores directamente. La produce Spark Streaming
en la Fase 1 (validación) cuando clasifica un mensaje como **error técnico** del dispositivo.

**Para el sensor de agua**, los mensajes que van a `/errores/agua/` son:

```python
df_agua_errores = df_agua_sin_imposibles.filter(
    (col("caudal_lts_s") < 0) |    # caudal negativo: físicamente imposible
    (col("caudal_lts_s") > 500) |  # caudal > 500 l/s: fuera de rango de cualquier tubería urbana
    (col("ph") < 0) |              # pH negativo: imposible
    (col("ph") > 14)               # pH > 14: imposible (escala pH va de 0 a 14)
)
```

El sensor agua los genera con `PROB_ERROR_TECNICO = 0.03` (3% de los mensajes): caudales
entre -20 y -0.5 l/s, o entre 500 y 700 l/s; pH entre -2 y -0.1, o entre 14.1 y 16.

**Para el sensor eléctrico**, van a `/errores/electrico/`:

```python
df_electrico_errores = df_electrico_raw.filter(
    (col("consumo_kw") < 0) | (col("consumo_kw") > 1000) |   # consumo negativo o > 1000 kW
    (col("tension_v") < 200) | (col("tension_v") > 250) |    # tensión fuera del rango operativo
    (col("frecuencia_hz") < 49.0) | (col("frecuencia_hz") > 51.0)  # frecuencia fuera de tolerancia
)
```

El sensor eléctrico los genera con `PROB_ERROR_TECNICO = 0.03`: consumo negativo o >1000 kW,
tensión entre 150–199.5 V o 250.5–270 V, frecuencia entre 47–48.9 Hz o 51.1–52.5 Hz.

Cada mensaje de error que escribe Streaming en HDFS incluye los campos:
`tipo_error`, `tipo_alerta`, `severidad`, `ts_alerta` (timestamp de la detección),
más todos los campos originales del sensor (`id_sensor`, `zona`, `timestamp` original).

### Proceso 4 batch — Conteo por sensor, día y tipo de error

```python
base = (
    df.withColumn("momento_error", F.coalesce(F.col("ts_alerta"), F.col("timestamp")))
    .filter(F.col("momento_error").isNotNull())
    .withColumn("dia", F.date_trunc("day", F.col("momento_error")))
    .withColumn("tipo_error_normalizado", F.coalesce(F.col("tipo_alerta"), F.col("tipo_error"), F.lit("error_desconocido")))
    .withColumn("zona_normalizada", F.coalesce(F.col("zona"), F.lit("desconocida")))
)

resultado = (
    base.groupBy("dia", "id_sensor", "tipo_error_normalizado", "zona_normalizada")
    .agg(F.count("*").alias("anomalias_dia"))
)
```

**`COALESCE(ts_alerta, timestamp)`**: el `ts_alerta` es el timestamp que Spark Streaming asignó
al detectar el error (fiable). El `timestamp` es el del mensaje original del sensor (puede estar
corrupto). Se usa el primero no nulo. Si ninguno está disponible (mensaje completamente corrupto),
la fila se descarta con el `filter`. Esto garantiza que todos los errores contados tienen una
referencia temporal fiable.

**`COALESCE(tipo_alerta, tipo_error, "error_desconocido")`**: Spark Streaming rellena ambos
campos en cada error técnico, con dos niveles de granularidad:
`tipo_error = "sensor_agua"` o `"sensor_electrico"` (categoría amplia, sirve para filtrar
por tipo de sensor), y `tipo_alerta = "error_tecnico_agua"` o `"error_tecnico_electrico"`
(categoría específica, sirve como etiqueta de fallo). El `COALESCE` prioriza `tipo_alerta`
para que el `tipo_error_normalizado` del Proceso 4 sea la etiqueta más informativa,
dejando espacio para nuevas categorías específicas en futuras versiones (por ejemplo,
`alerta_sanitaria_ph_persistente`). El fallback a `tipo_error` y luego a la constante
`"error_desconocido"` garantiza que la columna nunca queda nula.

**`anomalias_dia = COUNT(*)`**: número de mensajes erróneos que generó ese sensor ese día de
ese tipo. Un sensor con 3 errores un lunes y ninguno el resto de la semana es un evento puntual
(golpe, interferencia). Un sensor con `anomalias_dia > 5` durante 7 días consecutivos está
degradándose estructuralmente.


---

## Proceso 5 — Contaminación atmosférica por zona y mes

### Sensor: `sensor_contaminacion.py`

**Topic Kafka:** `sensores-contaminacion` | **Frecuencia:** cada 30 segundos

El sensor emite concentraciones físicas instantáneas en µg/m³, calibradas con los datos
de la Red de Vigilancia de la Calidad del Aire de Andalucía (RVCA) para Sevilla:

```json
{
  "id_sensor": "cont_002",
  "zona":      "Nervion",
  "co":        287.3,
  "no":        4.2,
  "no2":       18.7,
  "o3":        71.4,
  "so2":       3.1,
  "nh3":       1.8,
  "pm2_5":     7.3,
  "pm10":      11.6,
  "timestamp": "2026-03-14T09:00:30+00:00"
}
```

- **`pm2_5`** (µg/m³): partículas < 2.5 µm. Rango normal Sevilla: 3–10 µg/m³; hasta ~18 en
  hora punta. Calibrado con media anual RVCA 2023 (7–9 µg/m³). Umbral OMS: 15 µg/m³ anual.
  En evento crítico programado (Nervión, cada 10 min durante 4 min): 55–80 µg/m³.
- **`no2`** (µg/m³): dióxido de nitrógeno. Normal: 5–20 µg/m³; hasta ~36 en hora punta.
  Calibrado con RVCA 2023 (15–25 µg/m³ en zonas de tráfico). Límite UE: 40 µg/m³ anual.
- **`co`** (µg/m³): monóxido de carbono. Normal: 150–350 µg/m³. Ambos se modulan por
  `_factor_horario()`: ×1.40–1.80 en hora punta (7-10h, 18-21h); ×0.50–0.70 de madrugada.
- **`o3`** (µg/m³): ozono. Sube con radiación solar por formación fotoquímica: ×1.20–1.55
  en horas solares (12-18h). Normal: 40–90 µg/m³.
- La lluvia simulada internamente reduce todos los contaminantes por factor 0.75 (arrastre
  por precipitación). El sensor no mide lluvia; esa información la aporta Open-Meteo.

### Spark Streaming — Fase 1: Validación

```python
df_contaminacion_valido = df_contaminacion_raw.filter(
    (col("pm2_5") >= 0)  & (col("pm2_5")  <= 500) &
    (col("no2")  >= 0)   & (col("no2")    <= 500) &
    (col("co")   >= 0)   & (col("co")     <= 10000) &
    (col("o3")   >= 0)   & (col("o3")     <= 500) &
    ...
)
```

Los rangos de validación corresponden a los límites físicos absolutos de cada contaminante
(bien por encima de cualquier valor urbano realista, para no filtrar episodios extremos reales).

### Spark Streaming — Fase 3d: Agregación horaria → HDFS

```python
df_contaminacion_hora = (
    df_contaminacion_valido
    .withWatermark("timestamp", "2 minutes")
    .groupBy(window("timestamp", "2 minutes"), "zona")
    .agg(
        avg("pm2_5").alias("pm2_5_medio"),
        avg("no2").alias("no2_medio"),
        spark_max("co").alias("co_max"),
    )
    .withColumn("hora_local", col("window.start"))
)
# → HDFS /procesado/sensores/contaminacion/
```

| Campo en HDFS | Cómo se calcula | Por qué esta función |
|---|---|---|
| `pm2_5_medio` | `AVG(pm2_5)` de los ~120 mensajes de la ventana (30s × 2min) | La media refleja la exposición continuada; los picos puntuales son ruido |
| `no2_medio` | `AVG(no2)` de los ~120 mensajes de la ventana | Ídem — NO₂ varía suavemente con el tráfico |
| `co_max` | `MAX(co)` de los ~120 mensajes de la ventana | El CO puede acumularse en picos cortos y peligrosos; el máximo captura el peor momento |

### Proceso 5 batch — Agregación mensual

```python
.groupBy("mes", "zona")
.agg(
    F.avg("pm2_5_medio").alias("pm2_5_medio"),
    F.avg("no2_medio").alias("no2_medio"),
    F.max("co_max").alias("co_max"),
    F.count("*").alias("muestras"),
)
```

**`pm2_5_medio = AVG(pm2_5_medio)`**: media de las medias horarias del mes en esa zona.
Equivale estadísticamente a la media mensual de todas las lecturas individuales (por
linealidad de la media), asumiendo ventanas horarias de igual duración (siempre 1h en
producción). Es el valor de comparación con los límites legales:
- OMS 2021: 15 µg/m³ (media anual)
- UE Directiva 2008/50/CE: 25 µg/m³ (media anual)

**`no2_medio = AVG(no2_medio)`**: ídem para NO₂. Su evolución mensual refleja la
intensidad del parque de vehículos de combustión en cada barrio. Comparación:
- UE Directiva 2008/50/CE: 40 µg/m³ (media anual)

**`co_max = MAX(co_max)`**: el mayor pico de CO registrado en cualquier hora del mes.
Como `co_max` en HDFS ya es el `MAX` de ~120 lecturas de 30 segundos, este `MAX` extrae
el pico absoluto del mes: el peor momento de la peor hora. Señala episodios de
contaminación aguda (caravana prolongada, incendio cercano).


---

## Proceso 6 — Correlación lluvia–tráfico por zona y mes

### Fuentes: sensor de tráfico + API Open-Meteo

Este proceso combina dos orígenes de datos con granularidad horaria mediante un JOIN sobre
`hora_local`.

**Del sensor de tráfico** llegan los campos del HDFS ya descritos en el Proceso 2:
`hora_local`, `zona`, `congestion_media_hora`, `velocidad_media_hora`, `vehiculos_hora`.

**De Open-Meteo** llega el historial meteorológico de Sevilla descargado por el ETL batch
de APIs:

```json
{
  "hora_local":   "2026-03-14T09:00:00",
  "precipitation": 2.3,
  "weathercode":  61
}
```

- **`precipitation`**: precipitación acumulada en esa hora (mm). 0 = no llovió.
- **`weathercode`**: código WMO de condición meteorológica. Lluvia: 61, 63, 65, 80, 81, 82.

### Proceso 6 batch — JOIN y métricas de correlación

```python
cruce = (
    trafico_base.join(F.broadcast(meteo_base), on="hora_local", how="left")
    .withColumn("lluvia_bool", (F.col("precipitation") > 0).cast("int"))
    .withColumn("mes", F.date_trunc("month", F.col("hora_local")))
)
```

**`lluvia_bool = (precipitation > 0).cast("int")`**: convierte la precipitación continua
(mm) en variable binaria: `1` si llovió en esa hora (aunque fuera 0.1 mm), `0` si no.
Esta discretización es necesaria para calcular la correlación punto-biserial (variable
continua vs. binaria) y para separar directamente las distribuciones de congestión.

**JOIN left** sobre `hora_local`: cada hora de tráfico busca su registro meteorológico.
Si no hay dato meteorológico para una hora (fallo de la API), el registro de tráfico se
mantiene con `precipitation = null` y `lluvia_bool = null`, excluyéndolo de las
correlaciones sin eliminar la fila.

**`F.broadcast(meteo_base)`**: Open-Meteo tiene un único registro por hora (sin zona),
mucho más pequeño que el de tráfico (un registro por hora y zona). Enviarlo como broadcast
a todos los executors evita el costoso shuffle del JOIN estándar.

```python
resultado = cruce.groupBy("mes", "zona").agg(
    F.corr(F.col("lluvia_bool").cast("double"), F.col("congestion_media_hora")).alias("correlacion_lluvia_congestion"),
    F.avg(F.when(F.col("lluvia_bool") == 1, F.col("congestion_media_hora"))).alias("congestion_media_lluvia"),
    F.avg(F.when(F.col("lluvia_bool") == 0, F.col("congestion_media_hora"))).alias("congestion_media_seca"),
    F.sum(F.when(F.col("lluvia_bool") == 1, F.lit(1)).otherwise(F.lit(0))).cast("int").alias("muestras_lluvia"),
    F.sum(F.when(F.col("lluvia_bool") == 0, F.lit(1)).otherwise(F.lit(0))).cast("int").alias("muestras_seca"),
)
.withColumn("delta_congestion", F.col("congestion_media_lluvia") - F.col("congestion_media_seca"))
```

**`correlacion_lluvia_congestion = CORR(lluvia_bool, congestion_media_hora)`**

Coeficiente de correlación de Pearson. Spark implementa la fórmula estándar:

```
r = Σ[(x_i - x̄)(y_i - ȳ)] / √[Σ(x_i - x̄)² · Σ(y_i - ȳ)²]
```

donde `x = lluvia_bool` (0 o 1), `y = congestion_media_hora` (%). Varía entre -1 y 1.
`r ≈ 0.72` en Nervión en marzo: cuando llueve, la congestión sube consistentemente.
`r ≈ 0.12`: la lluvia apenas afecta al tráfico de esa zona (residencial poco transitada).

**`congestion_media_lluvia = AVG(congestion_media_hora) WHERE lluvia_bool = 1`**

`F.avg(F.when(cond, valor))` ignora los `null` que produce `when` en filas que no cumplen
la condición, actuando como un filtro condicional dentro del `groupBy`. Media de congestión
solo en horas en que llovió.

**`congestion_media_seca = AVG(congestion_media_hora) WHERE lluvia_bool = 0`**

Línea base de congestión normal de esa zona (sin lluvia).

**`delta_congestion = congestion_media_lluvia - congestion_media_seca`**

Impacto neto de la lluvia en puntos porcentuales de congestión. Si `delta = 23 pp` en
Nervión, la lluvia añade 23 puntos de congestión en ese barrio ese mes. Si `delta = 2 pp`,
la lluvia es prácticamente irrelevante. Valores negativos: la lluvia reduce el tráfico
(zonas de ocio donde la lluvia disuade las salidas).


---

## Proceso 7 — Correlación temperatura nocturna–ruido por zona y mes

### Sensor: `sensor_ruido.py`

**Topic Kafka:** `sensores-ruido` | **Frecuencia:** cada 30 segundos

El sensor emite una lectura física cruda del nivel sonoro instantáneo:

```json
{
  "id_sensor":  "ruido_001",
  "zona":       "Alameda",
  "leq_30s_db": 67.3,
  "timestamp":  "2026-03-14T23:30:00+00:00"
}
```

- **`leq_30s_db`**: Nivel Equivalente Continuo de presión sonora (Leq) en dB durante 30
  segundos. Cada zona tiene una `base_db` (54–64 dB) modulada por `_factor_horario()`.
  En zonas con `actividad_nocturna = True` (Alameda, Triana, Centro), el factor nocturno
  (23h-3h) es ×1.20–1.55. En zonas sin actividad nocturna (Nervión, Los Remedios, Macarena),
  el mismo horario tiene factor ×0.85–1.10.
  Los viernes y sábados por la noche (22h-3h) se aplica un factor adicional ×1.10–1.25.
  Con anomalía (8% de probabilidad): 66–84 dB.

### Spark Streaming — Fase 1: Validación

```python
df_ruido_valido = df_ruido_raw.filter(
    (col("leq_30s_db") >= 0) & (col("leq_30s_db") <= 140)
)
```

El rango físico del dB es 0 (silencio absoluto) a ~194 dB (umbral de dolor de la onda
de presión). 140 dB es el umbral de daño inmediato al oído; ningún entorno urbano lo
supera, por lo que es el límite de validación conservador.

### Spark Streaming — Fase 3d: Agregación horaria → HDFS

```python
df_ruido_hora = (
    df_ruido_valido
    .withWatermark("timestamp", "2 minutes")
    .groupBy(window("timestamp", "2 minutes"), "zona")
    .agg(
        avg(F.pow(lit(10), col("leq_30s_db") / lit(10))).alias("media_lineal")
    )
    .withColumn("leq_1h_db", lit(10) * F.log10(col("media_lineal")))
    .drop("media_lineal")
    .withColumn("hora_local", col("window.start"))
)
# → HDFS /procesado/sensores/ruido/
```

**Esta es la transformación más compleja de todo el pipeline de streaming.**

El dB es una escala logarítmica. Calcular `AVG(leq_30s_db)` directamente sería una
media aritmética de logaritmos, que da resultados incorrectos. La media correcta de
niveles sonoros es la **media energética logarítmica**:

```
Leq_total = 10 · log₁₀ [ (1/N) · Σ 10^(Li / 10) ]
```

donde `Li` es cada lectura individual en dB. El proceso es:

1. **`F.pow(10, col("leq_30s_db") / 10)`**: convierte cada dB a su valor lineal de
   intensidad sonora (W/m²). Por ejemplo, 60 dB → 10⁶ (en unidades lineales relativas).

2. **`avg(...).alias("media_lineal")`**: calcula la media aritmética de esas intensidades
   lineales. Esto es correcto porque la intensidad sonora sí es aditiva.

3. **`10 · log₁₀(media_lineal)`**: convierte la media lineal de vuelta a dB. El resultado
   es el `leq_1h_db`: el nivel equivalente de la hora completa en dB.

Ejemplo: dos lecturas de 60 dB y 70 dB.
- Media aritmética (incorrecta): (60+70)/2 = 65 dB.
- Media energética (correcta): 10·log₁₀[(10⁶ + 10⁷)/2] = 10·log₁₀(5.5×10⁶) ≈ 67.4 dB.

El límite legal de referencia (RD 1367/2007) es **45 dB(A)** en zonas residenciales
nocturnas. La OMS considera que superar 55 dB de noche en zona residencial causa
malestar severo.

### Proceso 7 batch — Filtro nocturno + JOIN + correlación

```python
ruido_base = (
    ruido.filter(F.col("hora_local").isNotNull())
    .select("hora_local", "zona", "leq_1h_db")
    .dropDuplicates(["hora_local", "zona"])
    .filter((F.hour("hora_local") >= 23) | (F.hour("hora_local") < 7))
)
```

**Filtro nocturno**: solo se mantienen filas cuya `hora_local` es ≥ 23:00 o < 07:00
(franja 23:00–06:59). El fenómeno que se investiga —más calor nocturno = más gente en
la calle = más ruido— es específico de la noche. Incluir horas diurnas diluiría la
señal con el ruido del tráfico y las actividades comerciales.

**De Open-Meteo** se usa el campo `temperature_2m`: temperatura del aire a 2 metros de
altura (°C) con granularidad horaria, ya disponible en HDFS `/procesado/apis/openmeteo/`.

```python
resultado = cruce.groupBy("mes", "zona").agg(
    F.corr(F.col("temperature_2m"), F.col("leq_1h_db")).alias("correlacion_temp_ruido"),
    F.avg(F.when(F.col("temperature_2m") > 25, F.col("leq_1h_db"))).alias("leq_media_noche_calida"),
    F.avg(F.when(F.col("temperature_2m") <= 25, F.col("leq_1h_db"))).alias("leq_media_noche_fria"),
    F.count("*").alias("muestras"),
)
.withColumn("delta_leq", F.col("leq_media_noche_calida") - F.col("leq_media_noche_fria"))
```

**`correlacion_temp_ruido = CORR(temperature_2m, leq_1h_db)`**

Correlación de Pearson entre dos variables continuas (temperatura y nivel sonoro):

```
r = Σ[(temp_i - temp̄)(leq_i - leq̄)] / √[Σ(temp_i - temp̄)² · Σ(leq_i - leq̄)²]
```

`r ≈ 0.81` en Triana en julio: cuando sube la temperatura nocturna, el ruido sube de forma
lineal y consistente (terrazas llenas, ventanas abiertas, gente en la calle).
`r ≈ 0.15` en una zona industrial: el ruido nocturno es independiente de la temperatura
(fuentes de ruido distintas: tráfico de mercancías, maquinaria).

**`leq_media_noche_calida = AVG(leq_1h_db) WHERE temperature_2m > 25`**

Media del nivel de ruido nocturno en horas con temperatura > 25 °C. El umbral de 25 °C
es la referencia de "noche cálida" en climatología mediterránea: a partir de ese punto
el comportamiento social nocturno cambia significativamente.

**`leq_media_noche_fria = AVG(leq_1h_db) WHERE temperature_2m ≤ 25`**

Línea base de ruido nocturno estructural de la zona.

**`delta_leq = leq_media_noche_calida - leq_media_noche_fria`**

Incremento de ruido en dB atribuible al calor nocturno. En escala logarítmica:
- +3 dB = el doble de energía sonora.
- +10 dB = percepción subjetiva del doble de volumen.

Un `delta_leq = 8 dB` en una zona residencial en agosto supone casi con certeza superar
el límite legal de 45 dB (si la base ya estaba en ~50 dB, con 8 dB más se llega a ~58 dB),
e implica malestar severo para los vecinos.


---

## Cuadro resumen — Cadena completa sensor → fórmula → decisión

| Proceso | Sensor (raw) | ETL Streaming → HDFS | Fórmula batch clave | Métrica producida | Decisión |
|---|---|---|---|---|---|
| **P1** Consumo eléctrico | `consumo_kw` cada 15s | `AVG(consumo_kw)`, `MAX(consumo_kw)` por zona/hora | `SUM(consumo_medio_kw)` = kWh mes; `MAX(consumo_max_kw)` | kWh/zona/mes, pico kW | Refuerzo de red, detección consumo anómalo, factura municipal |
| **P2** Ranking tráfico | `vehiculos_10s`, `velocidad_kmh` cada 10s | `(1 - AVG(vel)/50)×100 = congestion_pct` por zona/hora | `AVG(congestion)` por semana/franja + `dense_rank()` | Top 10 zonas congestionadas/franja/semana | Regulación semafórica, planificación obras |
| **P3** Renovables REE | MWh por tecnología/hora (API REE) | ETL batch normaliza timestamps | `SUM(MWh_ren)/SUM(MWh_total) > 0.70` | Días verdes/mes, % renovable medio | Cargas diferibles en días verdes, reporting sostenibilidad |
| **P4** Anomalías sensores | Mensajes inválidos detectados en Fase 1 | Streaming escribe `/errores/` en HDFS | `COUNT(*)` por sensor/día/tipo_error | Errores/sensor/día | Mantenimiento predictivo, SLA disponibilidad |
| **P5** Contaminación | `pm2_5`, `no2`, `co` cada 30s | `AVG(pm2_5)`, `AVG(no2)`, `MAX(co)` por zona/hora | `AVG(pm2_5_medio)`, `AVG(no2_medio)`, `MAX(co_max)` | Perfil calidad aire/barrio/mes | Protocolos ZBE, informes legales UE |
| **P6** Lluvia–tráfico | Tráfico/hora (HDFS) + Open-Meteo (API) | Ya agregado; JOIN sobre `hora_local` | `CORR(lluvia_bool, congestion%)` + `AVG` condicional | Correlación Pearson, delta congestión ±lluvia | Gestión preventiva en lluvia, drenaje viario |
| **P7** Calor–ruido | `leq_30s_db` cada 30s (solo 23-7h) | Media energética logarítmica → `leq_1h_db` | `CORR(temp, leq_dB)` + `AVG` condicional >25°C | Correlación Pearson, delta dB noche cálida/fría | Control ocio nocturno verano, mitigación térmica |

---

## Por qué el diseño es idempotente y auditable

Todos los procesos usan el helper `write_snapshot()` de `_historico_common.py`:

**1. `attach_grafana_timestamp()`**: añade `@timestamp` tomando el primer campo temporal
disponible con `COALESCE(mes, dia, semana_inicio, hora_local)`. Este campo es el eje
temporal que Grafana usa en todos los dashboards históricos.

**2. `save_json(df, hdfs_path)`**: escribe en HDFS con `coalesce(1)` (un único fichero por
ejecución) y `mode("overwrite")`. Cada ejecución produce un snapshot completo y limpio,
sobrescribiendo el anterior. Re-ejecutar el mismo proceso siempre da el mismo resultado
(**idempotencia**), esencial para auditoría y reproducibilidad.

**3. `index_to_es(df, index_name, id_fields)`**: genera un ID determinista por SHA-1 sobre
los campos clave (`["proceso", "zona", "mes"]`, por ejemplo). Esto convierte la escritura en
Elasticsearch en un **upsert idempotente**: si el documento ya existía con ese ID, se
actualiza; si no, se crea. Re-ejecutar el proceso no genera duplicados en Grafana.