# UrbanIQ Analytics S.L. — Plataforma de Datos Urbanos de Sevilla

> Plataforma Big Data de extremo a extremo para la gestión inteligente de una Smart City:
> ingesta de sensores IoT en tiempo real, enriquecimiento con APIs públicas, detección de
> anomalías y dashboards operativos para tráfico, energía, agua y contaminación.

![Python](https://img.shields.io/badge/Python-3.9+-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.0-E25A1C?logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-4.2-231F20?logo=apachekafka&logoColor=white)
![Hadoop](https://img.shields.io/badge/Apache%20Hadoop-3.4-66CCFF?logo=apachehadoop&logoColor=black)
![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.18-005571?logo=elasticsearch&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-11.5-F46800?logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-✓-2496ED?logo=docker&logoColor=white)

---

## Dashboards en producción

| Panel de Alertas | Tráfico en tiempo real |
|:---:|:---:|
| ![Alertas activas](img/alertas/alertas_activas.png) | ![Congestión por zona](img/trafico/congestion_tiempo_zona_porcentaje.png) |

| Energía — coste eléctrico por zona | Contaminación — PM2.5 vs OpenWeather |
|:---:|:---:|
| ![Coste eléctrico](img/energia/coste_electrico_medio_por_zona.png) | ![PM2.5](img/contaminacion/pm25_vs_openweather.png) |

---

## Stack técnico

| Capa | Tecnología | Rol en el sistema |
|---|---|---|
| **Ingesta streaming** | Apache Kafka 4.2 (KRaft) | Buffer distribuido para 5 topics de sensores IoT |
| **Procesamiento** | Apache Spark 4.0 (Streaming + Batch) | ETL, enriquecimiento, 7 procesos históricos |
| **Almacenamiento** | HDFS 3.4 (2 DataNodes) | Persistencia de raw, procesado y resultados |
| **Índice / búsqueda** | Elasticsearch 8.18 | Capa de acceso unificada para Grafana |
| **Visualización** | Grafana 11.5 | 5 dashboards operativos + Panel de Alertas |
| **APIs externas** | REE · Open-Meteo · OpenWeather | Contexto de precio, clima y calidad del aire |
| **Observabilidad** | Prometheus + JMX Exporter | Métricas de Kafka, Hadoop y Spark |
| **Infraestructura** | Docker Compose | Stack completo levantable con un comando |

---

## Documentación

- [BI.md](BI.md) — dashboards de Grafana y Business Intelligence
- [historicos.md](historicos.md) — procesos históricos Spark y ETL batch
- [Guia_ejecucion.md](Guia_ejecucion.md) — pasos para levantar y ejecutar el sistema

---

## 1. Escenario

### 1.1 Contexto

**UrbanIQ Analytics S.L.** es una empresa privada de gestión urbana inteligente con sede en Sevilla. El Ayuntamiento de Sevilla le ha adjudicado el contrato de gestión de datos de la ciudad tras años de funcionamiento de una organización pública que operaba con sistemas obsoletos: sensores sin mantenimiento, datos fragmentados en silos sin integrar y sin capacidad de procesamiento en tiempo real. La nueva plataforma no solo toma el relevo, sino que moderniza completamente la forma en que la ciudad se mide y se gestiona.

El proyecto consiste en construir la **Plataforma de Datos Urbanos de Sevilla**, un sistema Big Data completo que centraliza información de la ciudad en tiempo real y la transforma en conocimiento operacional. A diferencia de la organización pública anterior, UrbanIQ dispone de una red de sensores actualizada, APIs conectadas a fuentes de datos abiertos y una infraestructura de procesamiento capaz de detectar anomalías, generar alertas y producir informes históricos de forma automatizada.


### 1.2 Actor Principal

El equipo de UrbanIQ Analytics está compuesto por ingenieros de datos, analistas urbanos y operadores de plataforma que gestionan el sistema de forma continua. Su trabajo es doble: por un lado mantener la infraestructura técnica funcionando con fiabilidad; por otro, interpretar los datos recogidos para apoyar la toma de decisiones operativas sobre la ciudad. La plataforma les proporciona:

- Un panel de monitorización en tiempo real del estado de todos los sensores y servicios urbanos
- Alertas automáticas cuando se detectan anomalías en la ciudad (atascos graves, roturas en la red de agua, episodios de contaminación, ruido nocturno anómalo)
- Capacidad de generar informes históricos y bajo demanda para justificar decisiones de gestión ante el Ayuntamiento

### 1.3 Áreas de Datos Recogidas

| Área | Qué mide | Fuentes de datos | Uso en la gestión urbana |
|---|---|---|---|
| **Energía** | Consumo eléctrico por barrio, precio de la luz | Sensores eléctricos + API REE | Optimizar el alumbrado público; detectar consumos anómalos por zona |
| **Movilidad** | Tráfico, velocidad y congestión por intersección | Sensores tráfico | Gestionar la congestión; informar sobre rutas alternativas |
| **Agua** | Presión y caudal en la red, detección de anomalías | Sensores agua | Detectar roturas y fugas en tiempo real; alertar al servicio de mantenimiento |
| **Medioambiente** | Calidad del aire, ruido nocturno | Sensores contaminación + ruido + OpenWeather | Activar protocolos de contaminación; controlar el ruido en zonas residenciales |

### 1.4 Por Qué UrbanIQ Reemplaza a la Organización Pública Anterior

La organización pública anterior gestionaba la ciudad con herramientas que ya no eran adecuadas para la escala y la complejidad de Sevilla. Estos son los problemas concretos que motivaron el cambio:

**Sensores obsoletos y sin integración:** La red de sensores heredada estaba desactualizada, con dispositivos que fallaban con frecuencia y cuyos datos llegaban de forma fragmentada a distintos departamentos sin cruzarse entre sí. La nueva plataforma centraliza todos los flujos en un único sistema.

**Sin capacidad de respuesta en tiempo real:** La organización anterior procesaba los datos por lotes con días de retraso, lo que impedía reaccionar a incidencias en el momento en que ocurrían. UrbanIQ detecta anomalías en segundos gracias a Spark Streaming y Kafka.

**Informes manuales y sin trazabilidad:** Los informes que la antigua organización entregaba al Ayuntamiento se elaboraban manualmente, eran difíciles de reproducir y no tenían una fuente de datos clara. La nueva plataforma genera informes automatizados, auditables y basados en datos con origen documentado.

---

## 2. Arquitectura General del Sistema

### 2.1 Los Dos Flujos de Datos

El sistema recibe datos de dos tipos de fuentes completamente independientes que se complementan entre sí:

```
FLUJO BATCH (contexto externo, granularidad horaria o diaria según endpoint)
─────────────────────────────────────────────────────────────────────────────
APIs Públicas (REE / Open-Meteo / OpenWeather)
    └── Script Python (frecuencia variable según API: ver sección 5.2)
    └── HDFS /raw/apis/
    └── Spark Batch (ETL + limpieza)
    └── HDFS /procesado/apis/ultima_hora/  ← contexto vigente para el streaming
    └── HDFS /procesado/apis/              ← histórico para JOIN batch y Spark histórico

FLUJO STREAMING (pulso en vivo de la ciudad, cada 10-30s)
──────────────────────────────────────────────────────────
Sensores IoT Sintéticos (Python)
    └── Kafka (topics por tipo de sensor)
    └── Spark Streaming
        ├── Validación y clasificación de mensajes
        ├── Derivación de métricas operacionales [solo tráfico] (ventana 60s)
        │       └── vehiculos_min, velocidad_media_kmh, congestion_pct
        ├── Alertas inmediatas y sostenidas → Elasticsearch → Grafana (Panel de Alertas)
        ├── Enriquecimiento en tiempo real (JOIN con APIs en memoria)
        │       └── Conocimiento contextualizado → Elasticsearch → Grafana
        └── Ventana 1 hora (agregado) → HDFS /procesado/sensores/
```

### 2.2 El Rol de Elasticsearch como Capa Central de Visualización

Elasticsearch actúa como capa de acceso unificada entre Spark y la interfaz de visualización del proyecto. Tanto Spark Streaming como los procesos Spark Batch históricos escriben en Elasticsearch, y Grafana consulta el dato correspondiente según el dashboard.

La plataforma se desplegó originalmente pensando en dos interfaces — Kibana para alertas y Grafana para conocimiento enriquecido — pero durante la integración se decidió **consolidar todo en Grafana** y eliminar Kibana del stack. Los motivos:

- **Ahorro de memoria**: el laboratorio opera bajo restricciones de RAM (ver `mem_limit` de cada servicio en `docker-compose.yml`). Mantener dos UIs duplicaba el consumo sin aportar valor diferenciado.
- **Un único punto de operación**: el operador trabaja con una sola interfaz para alertas y para análisis contextualizado, reduciendo cambios de contexto.
- **Mismo mecanismo de consulta**: tanto los índices de alertas como los de conocimiento están en Elasticsearch, por lo que Grafana puede leer ambos con el mismo datasource. La distinción se hace a nivel de dashboard, no de interfaz.

Grafana presenta dos tipos de dashboard, cada uno consumiendo un tipo de dato:

| Qué escribe Spark | Origen | Dashboard Grafana | Para qué |
|---|---|---|---|
| Alertas de anomalías (sensor defectuoso, umbral superado, error técnico) | Spark Streaming | **Panel de Alertas** (índice `alertas-sensores`) | El operador gestiona y revisa los eventos anómalos como lista trazable, ordenada por severidad |
| Conocimiento enriquecido del streaming (cruces sensor + API) | Spark Streaming | **Dashboards temáticos** (Energía, Tráfico, Agua, Contaminación; índice `conocimiento-enriquecido`) | El operador ve el estado contextualizado de la ciudad en tiempo real |
| Resultados de los 7 procesos de agregación histórica | Spark Batch | **Dashboards temáticos**, secciones históricas (índices `historico-proceso-*`) | El operador consulta dashboards históricos (consumo mensual, correlaciones, sostenibilidad) |

Grafana se refresca consultando Elasticsearch cada 30-60 segundos (configurable). No recibe datos de Spark directamente — Elasticsearch es el intermediario en todos los flujos. Esto permite que el Panel de Alertas y los dashboards temáticos lean del mismo sistema sin duplicar infraestructura, y que Grafana sirva tanto datos en tiempo real como históricos bajo el mismo mecanismo de consulta.

```
Spark Streaming
        │
        ├── Alertas → Elasticsearch ← Grafana (Panel de Alertas — gestión de eventos)
        │
        └── Conocimiento enriquecido → Elasticsearch ← Grafana (dashboards temáticos en vivo)
                                              ▲
Spark Batch (7 procesos históricos) → HDFS /resultados/ ─┘
                                      (también indexado en Elasticsearch,
                                       consumido por la sección histórica de
                                       los dashboards temáticos)
```

### 2.3 El Cruce de Datos 

Una vez que ambos flujos han aterrizado en HDFS, Spark Batch los une mediante JOINs. La granularidad del JOIN depende de la fuente: los datos horarios (precio REE, Open-Meteo, OpenWeather) se cruzan con los sensores agregados por hora; el balance eléctrico de REE, que es diario, va directamente al procesamiento histórico de Spark sin pasar por el JOIN horario.

```
HDFS /procesado/sensores/  +  HDFS /procesado/apis/ (horario)
              └────────────── JOIN por hora ──────────┘
                                    │
                          HDFS /procesado/cruzado/
                                    │
                    Spark (agregaciones históricas)        ← también recibe /procesado/apis/ree/balance/ (diario) directamente
                                    │
                          HDFS /resultados/
                                    │
                          Elasticsearch (indexación)
                                    │
                            Grafana (dashboards)
```

**En esta plataforma hay dos cosas distintas:**

* Los cruces de la sección 5.1.1 son **enriquecimiento en tiempo real**. Spark Streaming cruza cada sensor con su contexto API y el resultado va a Elasticsearch (`conocimiento-enriquecido`). No se escribe en `/procesado/cruzado/`.
* Los procesos batch 6 y 7 sí materializan un JOIN histórico en HDFS y dejan una copia en `/procesado/cruzado/` sólo para trazabilidad antes de generar sus resultados en `/resultados/`.

| Sensor | Cruce en streaming | Salida en tiempo real | Batch histórico real |
|---|---|---|---|
| Sensor eléctrico | REE — precio €/MWh + Open-Meteo — temperatura + humedad | `conocimiento-enriquecido` | No hay JOIN batch de energía; el Proceso 1 lee `/procesado/sensores/electrico/` |
| Sensor tráfico | Open-Meteo — lluvia + código meteorológico | `conocimiento-enriquecido` | Proceso 6 lee `/procesado/sensores/trafico/` + `/procesado/apis/openmeteo/` y deja `/procesado/cruzado/trafico_clima/` |
| Sensor contaminación | OpenWeather — PM2.5/NO₂ + Open-Meteo — viento (velocidad + dirección) | `conocimiento-enriquecido` | No hay JOIN batch de contaminación; el Proceso 5 lee `/procesado/sensores/contaminacion/` |
| Sensor ruido | Open-Meteo — temperatura | `conocimiento-enriquecido` | Proceso 7 lee `/procesado/sensores/ruido/` + `/procesado/apis/openmeteo/` y deja `/procesado/cruzado/ruido_clima/` |
| Sensor agua | Open-Meteo — temperatura | `conocimiento-enriquecido` | No hay JOIN batch; el sensor sólo se contextualiza en streaming |

> **Nota:** El sensor de contaminación en streaming se valida con OpenWeather Air Quality y se contextualiza con la dirección del viento de Open-Meteo, pero eso no genera una carpeta `/procesado/cruzado/contaminacion/` en batch. El código batch de contaminación es el Proceso 5, que trabaja sólo con `/procesado/sensores/contaminacion/`.

> **Nota:** El sensor de agua no participa en ningún JOIN batch con APIs externas. Sí se enriquece en tiempo real en el streaming: la temperatura de Open-Meteo y el caudal del propio sensor actúan conjuntamente para distinguir si una caída de presión se debe al calor (consumo alto esperado) o a una fuga activa confirmada por dos métricas (ver Cruce 6 en sección 5.1.1). Las anomalías internas como el pH fuera de rango saludable (`ph < 6.5` o `ph > 8.5`) generan una alerta sanitaria operativa directamente en Grafana (Panel de Alertas); y el pH fuera de escala física (`ph < 0` o `ph > 14`) indica sensor defectuoso y se registra en `/errores/`.

### 2.4 Mapa de Carpetas HDFS — Referencia Rápida

A lo largo del documento se hace referencia constante a rutas HDFS. Este árbol simplificado muestra dónde aterriza cada tipo de dato para poder ubicarse sin tener que ir al final del documento.

```
/
├── raw/apis/                        ← JSONs crudos de REE, Open-Meteo y OpenWeather
│
├── procesado/
│   ├── apis/
│   │   ├── ree/precio/              ← Precio €/MWh horario (→ JOIN batch energía)
│   │   ├── ree/balance/             ← % renovable diario (→ Proceso 3 directo)
│   │   ├── openmeteo/               ← Temperatura, lluvia, viento, humedad horario
│   │   ├── openweather/             ← PM2.5, NO₂ horario
│   │   └── ultima_hora/             ← Último valor de cada API (contexto para streaming)
│   │
│   ├── sensores/                    ← Agregados horarios de cada sensor (→ JOIN batch, excepto agua que no participa en JOIN)
│   │   ├── electrico/
│   │   ├── trafico/
│   │   ├── agua/
│   │   ├── contaminacion/
│   │   └── ruido/
│   │
│   └── cruzado/                     ← Resultado de los JOINs sensor + API (→ Procesos 6 y 7)
│       ├── energia/
│       ├── trafico_clima/
│       ├── contaminacion/
│       └── ruido_clima/
│
├── errores/                         ← Errores técnicos de sensor (→ Proceso 4)
│
└── resultados/                      ← Salida final de los 7 procesos Spark históricos
```

---

## 3. Fuentes de Datos Reales — APIs (Capa Batch)

### 3.1 API de Red Eléctrica de España (REE)

**URL base:** `https://apidatos.ree.es`
**Autenticación:** ninguna, completamente pública
**Retardo de publicación:** 15-30 minutos sobre la hora cerrada anterior
**Límite de llamadas:** no documentado, sin restricciones para uso razonable

---

** Importante — Los dos endpoints de REE tienen granularidades distintas y sirven para propósitos diferentes en el proyecto. No se deben mezclar.**

---

#### Endpoint A — Precio de mercado (horario → contexto para streaming)

**Granularidad real:** hora (`time_trunc=hour`)
**Frecuencia de consulta:** cada hora — REE publica los precios de las 24h del día siguiente alrededor de las 20:15h; aunque la versión inicial suele publicarse en ese momento, pueden producirse actualizaciones o correcciones posteriormente, por lo que el proceso consulta el endpoint cada hora para garantizar que el JOIN horario utiliza la versión más reciente. La ventana de consulta puede configurarse para cubrir desde las 20:30h del día anterior hasta las 23:59h del día objetivo para garantizar que se recogen las 24 horas completas.
**Destino en el proyecto:** archivo histórico del precio horario en `HDFS /procesado/apis/ree/precio/` y contexto vigente para el streaming en `HDFS /procesado/apis/ultima_hora/ree_precio/`. Este dato no se guarda en `/procesado/cruzado/`; se consume en tiempo real en el Cruce 3 (eléctrico + REE) para Elasticsearch → Grafana.

| Endpoint | URL de ejemplo | Qué devuelve |
|---|---|---|
| Precio mercado | `/mercados/precios-mercados-tiempo-real?start_date=2026-04-14T00:00&end_date=2026-04-14T23:59&time_trunc=hour` | Precio €/MWh por hora |

Este es el único endpoint de REE que alimenta el Cruce 3 del streaming. Devuelve un registro por hora, lo que permite cruzarlo directamente con el agregado horario de consumo eléctrico por barrio generado por Spark Streaming.

#### Endpoint B — Balance eléctrico (diario → procesamiento histórico Spark)

**Granularidad real:** día (`time_trunc=day`) — REE no publica este endpoint con granularidad horaria
**Frecuencia de consulta:** una vez al día, ventana deslizante de 30 días
**Destino en el proyecto:** procesamiento histórico Spark → `HDFS /resultados/`

| Endpoint | URL de ejemplo | Qué devuelve |
|---|---|---|
| Balance eléctrico | `/balance/balance-electrico?start_date=2026-03-16T00:00&end_date=2026-04-14T23:59&time_trunc=day` | % renovable/no-renovable + demanda total por día |

Este endpoint **no participa en el JOIN horario con sensores**. Su granularidad es diaria y su propósito es alimentar el análisis histórico de Spark: cuántas horas/días al mes operó la red con mayoría de energía renovable. El resultado va directamente a los informes de sostenibilidad del Ayuntamiento.

**Estructura del JSON de respuesta (3 niveles de anidamiento):**

```json
{
  "data": {
    "type": "Balance de energía eléctrica",
    "attributes": { "title": "Balance de energía eléctrica" }
  },
  "included": [
    {
      "type": "Renovable",
      "attributes": {
        "content": [
          {
            "type": "Eólica",
            "groupId": "Renovable",
            "attributes": {
              "values": [
                { "value": 78024.6, "percentage": 0.46, "datetime": "2026-01-01T00:00:00.000+01:00" },
                { "value": 91300.2, "percentage": 0.51, "datetime": "2026-01-02T00:00:00.000+01:00" }
              ],
              "total": 6027203.7,
              "total-percentage": 0.6546
            }
          },
          {
            "type": "Solar fotovoltaica",
            "groupId": "Renovable",
            "attributes": {
              "values": [
                { "value": 0.0, "percentage": 0.0, "datetime": "2026-01-01T00:00:00.000+01:00" }
              ]
            }
          }
        ]
      }
    },
    {
      "type": "No-Renovable",
      "attributes": {
        "content": [
          {
            "type": "Nuclear",
            "groupId": "No-Renovable",
            "attributes": {
              "values": [
                { "value": 145065.9, "percentage": 0.38, "datetime": "2026-01-01T00:00:00.000+01:00" }
              ]
            }
          }
        ]
      }
    }
  ]
}
```

**Para qué sirve en el proyecto — dos caminos independientes:**

**Camino 1 — Precio de mercado → Cruce 3 en streaming → Elasticsearch → Grafana:**
El precio horario de REE se usa como contexto en memoria para el Cruce 3 del streaming. Junto con el consumo eléctrico actual, permite calcular el coste y clasificar si el evento es `impacto_economico_anom`, `consumo_alto_precio_bajo` o `situacion_controlada`. El resultado va directamente a Elasticsearch → Grafana. En el código actual no hay ningún proceso batch histórico que consuma el precio horario de REE.

**Camino 2 — Balance eléctrico → Spark (histórico) → Informe Ayuntamiento:**
El porcentaje diario de renovables en el mix nacional se procesa con Spark sobre los datos acumulados en HDFS. El proceso Spark agrega los datos de los últimos 30 días y calcula cuántos días al mes la red operó con más del 70% de energía verde. El resultado aparece en el informe mensual de sostenibilidad que UrbanIQ entrega al Ayuntamiento.

Estos dos caminos son independientes: el balance eléctrico nunca entra en el cruce horario con sensores, y el precio de mercado se usa sólo como contexto del streaming, no como entrada de un proceso batch histórico.

---

### 3.2 API de Open-Meteo (Meteorología)

**URL base:** `https://api.open-meteo.com/v1`
**Autenticación:** ninguna, completamente pública sin necesidad de registro ni token
**Granularidad:** horaria (parámetro `hourly=`)
**Frecuencia de actualización:** cada hora con resolución aproximada de 1 km para Europa
**Límite de llamadas:** hasta 10.000 llamadas/día en uso no comercial gratuito; sin límite estricto para uso razonable
**Frecuencia de consulta del proyecto:** cada hora

**Endpoint utilizado:**

| Endpoint | Configuración para Sevilla | Qué devuelve |
|---|---|---|
| Datos horarios | `latitude=37.3886`, `longitude=-5.9823`, `hourly=temperature_2m,precipitation,windspeed_10m,winddirection_10m,relativehumidity_2m,weathercode`, `timezone=Europe/Madrid` | Temp, lluvia, viento, humedad, código meteorológico, por hora |

**Parámetros del endpoint:**

| Parámetro | Valor para Sevilla | Descripción |
|---|---|---|
| `latitude` | `37.3886` | Latitud de Sevilla |
| `longitude` | `-5.9823` | Longitud de Sevilla |
| `hourly` | `temperature_2m,precipitation,windspeed_10m,winddirection_10m,relativehumidity_2m,weathercode` | Variables horarias solicitadas |
| `timezone` | `Europe/Madrid` | Zona horaria local |

**Variables recogidas:**

| Variable API | Unidad | Uso en el proyecto |
|---|---|---|
| `temperature_2m` | °C | Correlación consumo eléctrico, protocolo calor extremo |
| `precipitation` | mm | Correlación congestión tráfico, reducción contaminación |
| `windspeed_10m` | km/h | Dispersión de contaminantes |
| `winddirection_10m` | grados | Dirección del viento: determina si la contaminación detectada en una zona puede explicarse por arrastre desde una fuente cercana (Cruce 5 streaming y JOIN batch contaminación) |
| `relativehumidity_2m` | % | Refinamiento del consumo eléctrico esperado por calor: a igual temperatura, la humedad alta aumenta la presión sobre la climatización (Cruce 4) |
| `weathercode` | código WMO | Clasificación de la condición meteorológica: distingue lluvia, tormenta y niebla en el Cruce 1 para clasificar correctamente la congestión de tráfico según su causa real |

**Estructura del JSON de respuesta:**

```json
{
  "latitude": 37.39,
  "longitude": -5.98,
  "generationtime_ms": 0.32,
  "utc_offset_seconds": 7200,
  "timezone": "Europe/Madrid",
  "timezone_abbreviation": "CEST",
  "elevation": 7.0,
  "hourly_units": {
    "time": "iso8601",
    "temperature_2m": "°C",
    "precipitation": "mm",
    "windspeed_10m": "km/h",
    "winddirection_10m": "°",
    "relativehumidity_2m": "%",
    "weathercode": "wmo code"
  },
  "hourly": {
    "time": [
      "2026-04-14T00:00",
      "2026-04-14T01:00",
      "2026-04-14T02:00"
    ],
    "temperature_2m": [18.3, 17.8, 17.1],
    "precipitation":  [0.0,  0.0,  1.2],
    "windspeed_10m":  [12.5, 10.2, 14.8],
    "winddirection_10m": [195, 200, 210],
    "relativehumidity_2m": [65, 68, 75],
    "weathercode": [1, 1, 61]
  }
}
```

> **Nota sobre el formato:** a diferencia de otras APIs, Open-Meteo devuelve los datos en formato columnar (arrays paralelos indexados por posición) en lugar de registros individuales. El array `time` y cada variable tienen la misma longitud y están alineados por índice. El ETL en Spark debe hacer un `zip` o usar `posexplode` para reconstruir las filas.

**Códigos WMO relevantes para el proyecto:**

| Código | Significado 
|---|---
| 0 | Despejado 
| 1 | Cielo mayormente despejado 
| 2 | Parcialmente nuboso 
| 3 | Nublado 
| 45, 48 | Niebla 
| 61, 63, 65 | Lluvia (ligera/moderada/fuerte) 
| 80, 81, 82 | Chubascos 
| 95 | Tormenta 

**Para qué sirve en el proyecto:** la lluvia y la condición meteorológica afectan al tráfico y al consumo eléctrico. El viento dispersa o concentra la contaminación, y su dirección permite determinar si una lectura alta en una zona tiene origen en una fuente cercana. Las temperaturas extremas se relacionan con cambios en la demanda energética. La humedad refina la clasificación del consumo eléctrico por calor: a igual temperatura, un ambiente húmedo genera mayor uso de climatización. Open-Meteo tiene dos roles en el sistema: como contexto batch (su dato horario se cruza con los agregados de sensores en HDFS para el análisis histórico) y como contexto de streaming (su último valor se carga en memoria y enriquece cada mensaje de sensor en tiempo real, permitiendo clasificar eventos en el momento — ver Cruces 1, 2, 4, 5 y 6 en sección 5.1.1).

---

### 3.3  API de Calidad del Aire — OpenWeather

**URL base:** `https://api.openweathermap.org/data/2.5`
**Autenticación:** API Key incluida como parámetro `appid` en cada petición
**API Key del proyecto:** cargada desde variable de entorno `OPENWEATHER_API_KEY` (no incluir en código ni documentación)
**Granularidad:**  horaria (histórico)
**Frecuencia de consulta:** cada hora

---

####  1. Histórico de calidad del aire

**Endpoint:**

```
GET /air_pollution/history
```

**Parámetros:**

| Parámetro | Tipo | Descripción |
|---|---|---|
| `lat` | float | Latitud |
| `lon` | float | Longitud |
| `start` | int | Timestamp inicio |
| `end` | int | Timestamp fin |
| `appid` | string | API Key |

**Ejemplo:**

```
GET https://api.openweathermap.org/data/2.5/air_pollution/history?lat=37.3886&lon=-5.9823&start=1776124800&end=1776211200&appid=<OPENWEATHER_API_KEY>
```

**Respuesta:**

```json
{
  "coord": {...},
  "list": [
    {
      "main": { "aqi": 3 },
      "components": { ... },
      "dt": 1776124800
    }
  ]
}
```

**Características:**
- Datos por hora
- Lista de registros (`list`); cada elemento equivale a 1 hora

---

**Parámetros recogidos:** PM2.5, PM10, NO₂, CO, SO₂, O₃, NO, NH₃

**Para qué sirve en el proyecto:** proporciona datos de calidad del aire horarios para las coordenadas de Sevilla. Tiene dos roles en el sistema: como contexto batch (sus datos se cruzan con los sensores de contaminación en HDFS para validación histórica y construcción de series temporales de polución) y como contexto de streaming (su último valor se carga en memoria y se cruza en tiempo real con las lecturas del sensor de contaminación para validar si una lectura alta es un problema real o un posible fallo del dispositivo — ver Cruce 5 en sección 5.1.1).

---

## 4. Sensores IoT Sintéticos — Capa Streaming

Un script Python simula una red de sensores distribuidos por la ciudad. Cada sensor emite lecturas cada **10-30 segundos** directamente a Kafka. Los datos son sintéticos pero siguen patrones realistas: picos en horas punta, consumo bajo nocturno, anomalías aleatorias.

Los 5 tipos de sensor cubren las 4 áreas de gestión definidas en la sección 1.3: el sensor eléctrico cubre Energía; los sensores de tráfico cubren Movilidad; el sensor de agua cubre Agua; y los sensores de contaminación y ruido cubren Medioambiente. Todos los sensores tienen al menos una fuente externa con la que enriquecerse en el streaming; el sensor de agua no participa en el JOIN batch histórico pero sí se cruza con la temperatura de Open-Meteo en tiempo real (ver Cruce 6, sección 5.1.1).

**Filosofía de diseño de los sensores:** cada sensor emite únicamente lo que puede medir físicamente en su intervalo de disparo. No se emiten métricas derivadas ni agregadas en el mensaje crudo — esa responsabilidad recae exclusivamente en el ETL de Spark Streaming. Esto garantiza que los datos crudos son auténticos y reproducibles, y que el conocimiento útil (congestión, coste energético, riesgo de fuga) se produce de forma trazable y documentada en el pipeline.

---

### 4.1 Sensor Eléctrico

**Topic Kafka:** `sensores-electrico`
**Zonas:** Triana, Nervión, Macarena, Centro, Heliópolis, Polígono Sur, Polígono Norte
**Frecuencia:** cada 15 segundos
**Tipo de zona:** Polígono Norte es la única zona industrial (`tipo_zona = "industrial"`, base 420 kW); las seis restantes son residenciales (`tipo_zona = "residencial"`, base 260–360 kW). Polígono Sur, pese al nombre, se modela como residencial porque su perfil de consumo en el simulador sigue el patrón mañana/tarde de zona habitada y no el patrón industrial uniforme.

```json
{
  "id_sensor": "elec_042",
  "zona": "Triana",
  "tipo_zona": "residencial",
  "consumo_kw": 340.5,
  "tension_v": 228.5,
  "frecuencia_hz": 49.98,
  "timestamp": "2026-04-14T08:00:10+00:00"
}
```

Los tres campos de medición son lecturas físicas instantáneas del momento del disparo: `consumo_kw` es la potencia activa en ese instante medida por el analizador de red, `tension_v` es la tensión de la línea y `frecuencia_hz` es la frecuencia de la red en ese punto. No requieren derivación previa — el sensor ya emite la unidad correcta.

**Patrones simulados:**
- Consumo alto: 8:00-10:00h y 20:00-22:00h (horas punta residencial)
- Consumo bajo: 02:00-06:00h
- Zona industrial: consumo más uniforme, pico en horario laboral
- Anomalía aleatoria (5% probabilidad): `tension_v` entre 200V y 215V (tensión baja que genera **alerta operativa** pero no error técnico — el sensor funciona; es la red la que está en el límite inferior operativo, incluyendo el valor de frontera 200V) o `consumo_kw > 800` (consumo anormalmente alto que genera **alerta operativa** — el sensor funciona correctamente; es la zona la que está consumiendo por encima de lo esperado)

**Qué produce el ETL de este sensor:**

| Nivel | Campo | Cómo se obtiene | Usado en |
|---|---|---|---|
| Crudo (sensor) | `consumo_kw`, `tension_v`, `frecuencia_hz` | Lectura física instantánea | Alertas inmediatas → Grafana, Cruces 4 y 5 streaming |
| Operacional (ETL batch 1h) | `consumo_medio_kw`, `consumo_max_kw`, `tension_media_v` | `avg()` y `max()` sobre ventana horaria | JOIN batch con REE y Open-Meteo → HDFS |

---

### 4.2 Sensor de Tráfico

**Topic Kafka:** `sensores-trafico`
**Zonas:** Intersecciones principales de Sevilla
**Frecuencia:** cada 10 segundos

```json
{
  "id_sensor": "traf_017",
  "zona": "Nervión",
  "interseccion": "Av_Kansas_City_C_Luis_Montoto",
  "vehiculos_10s": 7,
  "velocidad_kmh": 18.3,
  "timestamp": "2026-04-14T08:15:30+00:00"
}
```

`vehiculos_10s` es el número de vehículos detectados durante los 10 segundos transcurridos desde el disparo anterior — lo que el sensor de bucle inductivo o radar puede contar físicamente en su intervalo. `velocidad_kmh` es la velocidad media de los vehículos detectados en ese mismo intervalo, calculable directamente por el hardware del sensor.

El sensor **no emite** `vehiculos_min` ni `congestion_pct` porque ambas métricas requieren acumular varias lecturas antes de ser válidas: un sensor que acaba de disparar lleva 10 segundos observando y no puede afirmar cuántos coches pasan por minuto. Esas métricas las produce el ETL de Spark Streaming sobre una ventana de 60 segundos (6 lecturas consecutivas), garantizando que el dato es estadísticamente representativo antes de mostrarse en el panel o usarse en alertas.

**Patrones simulados:**
- Congestión alta: 8:00-9:30h y 17:30-19:30h
- Congestión baja: 00:00-06:00h
- Aumenta un 25% cuando llueve (correlación observable tanto en el streaming enriquecido como en el JOIN posterior con Open-Meteo)
- Anomalía: congestión derivada `congestion_pct > 95` sostenida más de 10 minutos

**Qué produce el ETL de este sensor:**

| Nivel | Campo | Cómo se obtiene | Usado en |
|---|---|---|---|
| Crudo (sensor) | `vehiculos_10s`, `velocidad_kmh` | Lecturas físicas del intervalo de 10s | Validación, acumulación en ventana |
| Operacional (ETL streaming, ventana 60s) | `vehiculos_min`, `velocidad_media_kmh`, `congestion_pct` | Derivación sobre 6 lecturas consecutivas | Panel Grafana en vivo, alertas Grafana (Panel de Alertas), Cruces streaming |
| Operacional (ETL batch 1h) | `congestion_media_hora`, `vehiculos_hora`, `velocidad_media_hora` | `congestion_media_hora` y `velocidad_media_hora`: `avg()` sobre las ventanas de 60s de esa hora. `vehiculos_hora`: `sum()` directo sobre las lecturas crudas `vehiculos_10s` de esa hora (no sobre `vehiculos_min`, que procede de ventanas deslizantes solapadas y sobrecontaría el total) | JOIN batch con Open-Meteo → HDFS |

Las fórmulas de derivación del ETL streaming (ventana 60s) están documentadas en la sección 5.1.

---

### 4.3 Sensor de Agua

**Topic Kafka:** `sensores-agua`
**Zonas:** Nodos de la red de distribución
**Frecuencia:** cada 20 segundos

```json
{
  "id_sensor": "agua_056",
  "zona": "Heliópolis",
  "presion_bar": 3.2,
  "caudal_lts_s": 142.8,
  "ph": 7.1,
  "timestamp": "2026-04-14T08:00:05+00:00"
}
```

Los tres campos son lecturas físicas instantáneas: `presion_bar` es la presión de la red en ese nodo en el momento del disparo, `caudal_lts_s` es el caudal en litros por segundo medido por el caudalímetro del nodo (tasa instantánea, no acumulado del intervalo), y `ph` es el nivel de acidez del agua en ese punto. Las tres métricas son directamente comparables entre sensores con distintas frecuencias de disparo porque no dependen del intervalo — son instantáneas.

**Patrones simulados:**
- Presión alta: 22:00-06:00h (menor consumo)
- Presión baja: 07:00-09:00h (ducha matinal)
- Caudal alto: correlacionado con presión baja en hora punta (consumo esperado)
- Anomalía crítica: `presion_bar < 1.5` con `caudal_lts_s > 200` simultáneamente (fuga activa confirmada por dos métricas: la red pierde presión y el flujo no cae, lo que indica salida de agua fuera de la red)
- Anomalía: `ph < 6.5` o `ph > 8.5` (problema de calidad del agua)

> **Nota sobre `ph`:** Este campo no tiene correspondencia en ninguna API externa. Es una métrica interna de calidad de la red de distribución. La validación técnica (sección 5.1) descarta únicamente valores físicamente imposibles (`ph < 0` o `> 14`). Las anomalías operativas (`ph < 6.5` o `ph > 8.5`) no generan un mensaje inválido sino una **alerta crítica de protocolo sanitario** emitida directamente por Spark Streaming a Elasticsearch → Grafana (Panel de Alertas), sin mover el mensaje a `/errores/`. Por tanto, el proceso Spark de auditoría de errores (que cuenta fallos leyendo de `/errores/`) no contabiliza estas alertas de pH; son trazadas exclusivamente en el panel de alertas en tiempo real.

**Qué produce el ETL de este sensor:**

| Nivel | Campo | Cómo se obtiene | Usado en |
|---|---|---|---|
| Crudo (sensor) | `presion_bar`, `caudal_lts_s`, `ph` | Lecturas físicas instantáneas | Alertas inmediatas → Grafana, Cruce 6 streaming |
| Operacional (ETL batch 1h) | `presion_media_bar`, `presion_min_bar`, `caudal_medio_lts_s`, `ph_medio` | `avg()` y `min()` sobre ventana horaria | HDFS `/procesado/sensores/agua/` — trazabilidad de la red e historial de incidencias disponible para auditoría |

---

### 4.4 Sensor de Contaminación

**Topic Kafka:** `sensores-contaminacion`
**Zonas:** Puntos estratégicos de la ciudad
**Frecuencia:** cada 30 segundos

```json
{
  "id_sensor": "cont_029",
  "zona": "Poligono_Sur",
  "co": 487.2,
  "no": 2.1,
  "no2": 68.4,
  "o3": 94.7,
  "so2": 4.1,
  "nh3": 2.3,
  "pm2_5": 22.4,
  "pm10": 35.1,
  "timestamp": "2026-04-14T08:00:12+00:00"
}
```

Todos los campos en **µg/m³**, igual que OpenWeather Air Quality, lo que permite el JOIN de validación directo sin conversión de unidades. Son concentraciones instantáneas — lo que el sensor electroquímico u óptico detecta en el momento del disparo. No requieren derivación: la concentración de un contaminante en el aire es un estado presente, no una magnitud acumulada. Los campos `so2` y `nh3` se han añadido para alinear completamente los 8 componentes que devuelve OpenWeather, con rangos realistas para Sevilla: `so2` entre 1–15 µg/m³ y `nh3` entre 0.5–5 µg/m³.

**Patrones simulados:**
- `no2` alto (> 60 µg/m³): horas punta de tráfico (correlación con sensores de tráfico)
- `pm2_5` alto (> 25 µg/m³): viento bajo + tráfico intenso
- `o3` alto (> 120 µg/m³): días soleados de verano con temperatura alta (fotoquímico)
- `co` alto (> 800 µg/m³): congestión severa sostenida en zona de tráfico denso
- Reducción generalizada de contaminantes cuando llueve (correlación observable tanto en el streaming enriquecido como en el JOIN posterior con Open-Meteo)
- Anomalía: `pm2_5 > 50 µg/m³` (límite legal OMS)

**Qué produce el ETL de este sensor:**

| Nivel | Campo | Cómo se obtiene | Usado en |
|---|---|---|---|
| Crudo (sensor) | `pm2_5`, `no2`, `co`, `o3`, etc. | Concentraciones físicas instantáneas | Alertas inmediatas → Grafana, Cruce 5 streaming |
| Operacional (ETL batch 1h) | `pm2_5_medio`, `no2_medio`, `co_max` | `avg()` y `max()` sobre ventana horaria | JOIN batch con OpenWeather y Open-Meteo → HDFS |

---

### 4.5 Sensor de Ruido

**Topic Kafka:** `sensores-ruido`
**Zonas:** Zonas residenciales y de ocio nocturno
**Frecuencia:** cada 30 segundos

```json
{
  "id_sensor": "ruido_011",
  "zona": "Alameda",
  "leq_30s_db": 71.3,
  "timestamp": "2026-04-14T00:30:00+00:00"
}
```

`leq_30s_db` es el nivel equivalente continuo de presión sonora (Leq) medido sobre la ventana de 30 segundos del sensor, expresado en decibelios. Un sonómetro no puede emitir un dB puntual útil — el nivel sonoro fluctúa cientos de veces por segundo y un valor instantáneo puro carece de significado operacional. El estándar acústico es el Leq(T): la media energética del nivel sonoro durante el intervalo T, que el hardware del sensor calcula internamente antes de emitir el mensaje. El nombre del campo incluye el intervalo (`30s`) para dejar explícito de qué tipo de Leq se trata y evitar ambigüedad al agregar.

**Patrones simulados:**
- Nivel alto: 23:00-03:00h en zonas de ocio (viernes y sábado)
- Correlación con temperatura: noches cálidas (>25°C) generan más actividad exterior
- Nivel bajo: días laborables nocturnos
- Anomalía: `leq_30s_db > 65` entre 23:00 y 07:00

**Qué produce el ETL de este sensor:**

| Nivel | Campo | Cómo se obtiene | Usado en |
|---|---|---|---|
| Crudo (sensor) | `leq_30s_db` | Leq(30s) calculado internamente por el hardware | Alerta nocturna inmediata → Grafana, Cruce 2 streaming |
| Operacional (ETL batch 1h) | `leq_1h_db` | Media energética logarítmica sobre 120 lecturas de 30s (ver sección 5.1) | JOIN batch con Open-Meteo → HDFS → Proceso 7 |

> **Por qué no se usa `avg()` para agregar el ruido:** los decibelios son una escala logarítmica. Hacer la media aritmética de valores en dB produce un resultado físicamente incorrecto que subestima los picos. La agregación correcta es la media energética: `leq_1h_db = 10 × log10( (1/n) × Σ 10^(leq_30s_db_i / 10) )`. Esto aplica exclusivamente al paso de agregación horaria para HDFS; la lectura cruda de 30s que va al panel en tiempo real y a las alertas no requiere ninguna transformación.

---

## 5. ETL y Procesamiento

### 5.1 ETL en Spark Streaming (Sensores — Tiempo Real)

Cada mensaje que llega de Kafka pasa por un pipeline de cuatro fases antes de ramificarse hacia sus destinos. La distinción entre categorías de validación es importante y se basa en una pregunta concreta:

- **Valores físicamente imposibles** — ¿puede este valor existir en la realidad bajo cualquier circunstancia? Si la respuesta es no, se descarta. Ejemplos: `velocidad_kmh < 0` (una velocidad no puede ser negativa), `leq_30s_db = -10` (el sonido no puede ser negativo), concentraciones de contaminantes negativas. Estos valores no dicen nada útil ni siquiera sobre el estado del hardware. Se **descartan silenciosamente** sin registro. El filtro de rango sobre `congestion_pct` (0–100) se aplica al final de la Fase 2 como filtro de seguridad post-derivación, ya que ese campo no existe hasta que Spark lo calcula.

- **Errores técnicos de sensor** — el valor es físicamente posible, pero está fuera del rango operativo del dispositivo concreto. Esto indica que el sensor probablemente está fallando. Ejemplo: `tension_v = 180V` (físicamente posible en una red, pero fuera del margen de operación normal de 200–250V). Se **mueven a `/errores/`** para auditoría y generan una alerta en Grafana (Panel de Alertas).

- **Alertas operativas** — el sensor funciona correctamente y el valor es válido, pero supera un umbral de negocio que requiere atención. El mensaje se **procesa con normalidad** y se emite una alerta a Elasticsearch → Grafana (Panel de Alertas). No va a `/errores/` porque el problema no es el sensor sino la realidad que está midiendo.

**Validaciones por tipo de sensor:**

**Valores físicamente imposibles → se descartan silenciosamente**

| Sensor | Condición | Motivo del descarte |
|---|---|---|
| Tráfico | `velocidad_kmh < 0` | Velocidad negativa es imposible |
| Tráfico | `vehiculos_10s < 0` | Conteo negativo de vehículos es imposible |
| Contaminación | `pm2_5 < 0`, `no2 < 0`, `co < 0`, `o3 < 0`, `no < 0`, `so2 < 0`, `nh3 < 0` o `pm10 < 0` | Concentración negativa es imposible |
| Contaminación | `pm2_5 > 500`, `no2 > 500`, `co > 10000`, `o3 > 500`, `no > 500`, `so2 > 500`, `nh3 > 200` o `pm10 > 1000` | Muy por encima de cualquier valor físicamente posible |
| Ruido | `leq_30s_db < 0` | Nivel de sonido negativo es imposible |
| Ruido | `leq_30s_db > 140` | Supera el umbral físico del dolor; imposible en entorno urbano |
| Agua | `presion_bar <= 0` | Presión nula o negativa es imposible en una tubería activa |
| Cualquiera | Timestamp nulo o malformado | Mensaje irrecuperable sin referencia temporal |
| Cualquiera | ID de sensor ausente | Mensaje irrecuperable sin identificador de origen |

**Errores técnicos de sensor → se mueven a `/errores/` + alerta en Grafana (Panel de Alertas)**

| Sensor | Condición | Interpretación |
|---|---|---|
| Eléctrico | `consumo_kw < 0` o `> 1000` | Lectura fuera del rango operativo del sensor |
| Eléctrico | `tension_v < 200V` o `> 250V` | Tensión fuera del margen de la red; dispositivo defectuoso |
| Eléctrico | `frecuencia_hz < 49` o `> 51` | Frecuencia fuera del margen de la red; dispositivo defectuoso |
| Agua | `caudal_lts_s < 0` | Lectura de caudal negativa; indica sensor defectuoso |
| Agua | `caudal_lts_s > 500` | Lectura fuera del rango operativo del nodo de distribución; sensor defectuoso |
| Agua | `ph < 0` o `> 14` | Fuera de la escala física del pH; sensor defectuoso |

**Alertas operativas → el mensaje se procesa con normalidad + alerta a Elasticsearch → Grafana (Panel de Alertas)**

| Sensor | Condición | Alerta generada |
|---|---|---|
| Agua | `ph < 6.5` o `ph > 8.5` | Alerta sanitaria: agua fuera de rango saludable (el sensor funciona correctamente) |
| Agua | `presion_bar < 1.5` (y `> 0`) | Alerta crítica: posible rotura o fuga en la red de distribución (valores `<= 0` se descartan como físicamente imposibles) |
| Agua | `presion_bar < 1.5` (y `> 0`) + `caudal_lts_s > 200` simultáneamente | Alerta crítica reforzada: fuga activa confirmada por dos métricas — escalar a mantenimiento de inmediato |
| Ruido | `leq_30s_db > 65` entre 23:00 y 07:00 | Alerta de ruido nocturno excesivo en zona residencial |
| Eléctrico | `tension_v` entre 200V y 215V | Alerta de tensión baja en la red: valor en límite inferior operativo (200V inclusive) |
| Eléctrico | `consumo_kw > 800` | Alerta de consumo anormalmente alto: zona por encima del umbral esperado (el sensor funciona; la red es el origen del evento) |
| Tráfico | `congestion_pct > 95` sostenido 10 min | Alerta de congestión crítica sostenida en intersección (opera sobre la velocidad media de la ventana de 10 min — ver código más abajo) |
| Contaminación | `pm2_5 > 50` sostenido 3 horas | Alerta de episodio de contaminación prolongado — escalar a Medio Ambiente |

> **Nota:** las alertas de presión del agua se generan siempre que se cumpla la condición, independientemente del contexto climático. El Cruce 6 (enriquecimiento en streaming) añade después la temperatura y el caudal para que el operador pueda interpretar si la causa es un consumo elevado por calor o una rotura real, pero no suprime la alerta inicial.

**Pipeline completo del mensaje — cuatro fases en orden:**

```
Mensaje crudo de Kafka
        │
        ▼
FASE 1 — Validación (físicamente imposible / error técnico / alerta operativa)
        │
        ▼
FASE 2 — Derivación de métricas operacionales [solo tráfico]
        │   Ventana deslizante de 60s sobre vehiculos_10s y velocidad_kmh
        │   → vehiculos_min, velocidad_media_kmh, congestion_pct
        │
        ▼
FASE 3 — Ramificación paralela
        ├── 3a. Detección de anomalía sostenida (ventana temporal)
        │       └── Si la condición se mantiene durante X tiempo → Alerta → Elasticsearch → Grafana (Panel Alertas)
        │
        ├── 3b. Alertas operativas inmediatas (sin ventana, solo para condiciones puntuales)
        │       └── Alerta puntual → Elasticsearch → Grafana (Panel Alertas)
        │
        ├── 3c. Enriquecimiento con contexto externo en tiempo real
        │       └── JOIN con último dato de API cargado en memoria
        │       └── Conocimiento contextualizado → Elasticsearch → Grafana
        │
        └── 3d. Acumulación en ventana temporal de 1 hora
                └── Spark agrega: avg(), max(), min() por zona y hora
                └── Para ruido: media energética logarítmica (no avg)
                └── Escribe JSON en HDFS /procesado/sensores/
```

**Fase 2 — Derivación de métricas operacionales del sensor de tráfico**

El sensor de tráfico emite `vehiculos_10s` y `velocidad_kmh` como datos crudos. Antes de que estos valores entren en las fases de alertas y enriquecimiento, Spark Streaming los transforma en métricas operacionales sobre una ventana deslizante de 60 segundos (6 lecturas consecutivas por intersección):

```python
from pyspark.sql.functions import window, sum as spark_sum, avg, col

VELOCIDAD_LIBRE_KMH = 50.0  # único valor global; parametrizable si se extiende el modelo

df_trafico_derivado = df_trafico_raw \
    .groupBy(
        window("timestamp", "60 seconds", "10 seconds"),  # ventana deslizante
        "id_sensor",
        "zona",
        "interseccion"
    ) \
    .agg(
        spark_sum("vehiculos_10s").alias("vehiculos_min"),
        avg("velocidad_kmh").alias("velocidad_media_kmh")
    ) \
    .withColumn(
        "congestion_pct",
        (1 - col("velocidad_media_kmh") / VELOCIDAD_LIBRE_KMH) * 100
    ) \
    .filter(col("congestion_pct").between(0, 100))  # filtro de seguridad post-derivación
```

> **Nota sobre la fórmula de congestión:** `congestion_pct = 100 × (1 - velocidad_media / velocidad_libre)` es el modelo de congestión basado en velocidad, estándar en sistemas de tráfico urbano. Cuando la velocidad media se acerca a la velocidad libre (sin coches), la congestión tiende a 0%. Cuando el tráfico frena completamente, tiende a 100%. `VELOCIDAD_LIBRE_KMH` es un valor global único en la implementación actual; podría parametrizarse por intersección si se extiende el modelo.

A partir de esta fase, los procesos downstream de alertas y enriquecimiento trabajan con `vehiculos_min`, `velocidad_media_kmh` y `congestion_pct` — nunca con los campos crudos directamente. La única excepción es la agregación horaria para HDFS, donde `vehiculos_hora` se calcula como `sum(vehiculos_10s)` sobre las lecturas crudas de la hora para evitar el doble conteo que producirían las ventanas deslizantes solapadas (ver sección 4.2).

**Anomalías sostenidas — ventanas temporales por sensor:**

Las alertas sostenidas no se generan con cada mensaje individual que supera el umbral. Los mensajes que superan el umbral se acumulan en una ventana temporal, y solo si la condición se mantiene durante todo ese intervalo sin bajar del umbral se genera la alerta. Esto evita falsas alarmas por picos puntuales.

| Sensor | Condición | Ventana | Alerta generada |
|---|---|---|---|
| Tráfico | `congestion_pct > 95` calculado sobre la velocidad media de la ventana | 10 minutos | Congestión crítica sostenida en intersección X |
| Contaminación | `pm2_5 > 50` (mínimo de la ventana) | 3 horas | Episodio de contaminación prolongado — escalar a Medio Ambiente |

**Código de ejemplo — ventana de anomalía sostenida (tráfico):**

```python
from pyspark.sql.functions import window, avg, col, lit

VELOCIDAD_LIBRE_KMH = 50.0

# Opera directamente sobre los datos crudos validados del sensor.
# Una sola agregación con watermark: se calcula la velocidad media en
# la ventana de 10 min y de ahí se deriva la congestión.
df_trafico_valido \
    .withWatermark("timestamp", "2 minutes") \
    .groupBy(
        window("timestamp", "10 minutes"),
        "id_sensor",
        "zona"
    ) \
    .agg(avg("velocidad_kmh").alias("velocidad_media")) \
    .withColumn(
        "congestion_pct",
        (lit(1) - col("velocidad_media") / lit(VELOCIDAD_LIBRE_KMH)) * lit(100)
    ) \
    .filter(col("congestion_pct") > 95)
```

> **Por qué calcular la congestión en una sola agregación sobre crudos:** un enfoque inicial intuitivo sería derivar `congestion_pct` en la ventana de 60s de la Fase 2 y luego comprobar en otra ventana de 10 min si esa congestión derivada se mantuvo siempre por encima del umbral con `min()`. Eso convierte la operación en una **agregación encadenada con watermark**, donde el watermark del segundo nivel depende del avance del primero. En Spark Structured Streaming en modo append este patrón es problemático: las ventanas del segundo nivel rara vez llegan a cerrarse en la práctica y la alerta no se emite. Calculando la congestión directamente sobre la velocidad media de la ventana de 10 min se obtiene un único nivel de agregación, equivalente semánticamente ("la velocidad media en 10 min fue muy baja" = "hubo congestión sostenida") y técnicamente robusto. La diferencia es de método de cálculo, no de pregunta de negocio.

El mismo patrón se aplica a contaminación (ventana de 3 horas sobre `pm2_5`) con `min(pm2_5)`, donde la única agregación temporal es la del propio cruce sin pasar por una fase intermedia.

**Código de ejemplo — ventana de agregación horaria para HDFS:**

```python
from pyspark.sql.functions import window, avg, max, min
import pyspark.sql.functions as F

# Eléctrico, agua, contaminación — media aritmética estándar
df_sensores_hora = df_kafka \
    .groupBy(
        window("timestamp", "1 hour"),
        "zona"
    ) \
    .agg(
        avg("consumo_kw").alias("consumo_medio_kw"),
        max("consumo_kw").alias("consumo_max_kw"),
        avg("tension_v").alias("tension_media_v")
    )

# Ruido — media energética logarítmica (NO usar avg directamente)
# leq_1h_db = 10 × log10( (1/n) × Σ 10^(leq_30s_db / 10) )
df_ruido_hora = df_ruido \
    .groupBy(
        window("timestamp", "1 hour"),
        "zona"
    ) \
    .agg(
        F.avg(F.pow(F.lit(10), col("leq_30s_db") / 10)).alias("media_lineal")
    ) \
    .withColumn(
        "leq_1h_db",
        F.lit(10) * F.log10(col("media_lineal"))
    ) \
    .drop("media_lineal")
```

> **Por qué la media logarítmica para ruido:** los decibelios son una escala logarítmica. Hacer `avg("leq_30s_db")` produce un resultado que subestima los picos de ruido, lo que haría que la correlación temperatura–ruido del Proceso 7 apareciera más débil de lo real. La media energética es el estándar acústico (ISO 1996) para agregar mediciones Leq de distinta duración.

**Recorrido completo de un dato de sensor — ejemplo con tráfico:**

```
1. El script sensor_trafico.py emite cada 10 segundos un mensaje a Kafka:
   {"id_sensor": "traf_017", "zona": "Nervión", "interseccion": "Av_Kansas_City_C_Luis_Montoto",
    "vehiculos_10s": 7, "velocidad_kmh": 18.3, "timestamp": "2026-04-14T09:00:10+00:00"}

2. Spark Streaming lee ese mensaje de Kafka y lo valida (Fase 1).
   velocidad_kmh >= 0 y vehiculos_10s >= 0 → mensaje válido.

3. Fase 2 — Derivación (ventana deslizante 60s, 6 lecturas de esta intersección):
   → vehiculos_min = sum(vehiculos_10s) = 42
   → velocidad_media_kmh = avg(velocidad_kmh) = 18.3 km/h
   → congestion_pct = 100 × (1 - 18.3 / 50) = 63.4%

4. congestion_pct = 63.4%, dentro del rango normal. El mensaje derivado entra en tres procesos paralelos:
   — Ventana de alerta sostenida (10 minutos): si congestion_pct > 95% durante 10 minutos
     seguidos sin bajar del umbral, se genera la alerta a Elasticsearch → Grafana (Panel de Alertas).
     Un valor de 63.4% no la activa.
   — Enriquecimiento en tiempo real (Cruce 1): Spark cruza con Open-Meteo cargado en memoria:
     precipitation=0.0mm → congestión sin lluvia.
     Resultado a Elasticsearch → Grafana: "Nervión 63.4% — sin lluvia, congestión normal".
   — Ventana de agregación horaria (09:00–10:00): el mensaje derivado se acumula
     junto al resto de lecturas de esa hora.

5. Al cerrar la ventana horaria, Spark agrega los datos de esa hora para Nervión:
   → congestion_media_hora = avg(congestion_pct de las ventanas de 60s derivadas) = 63.4%
   → velocidad_media_hora = avg(velocidad_media_kmh de las ventanas de 60s derivadas) = 18.3 km/h
   → vehiculos_hora = sum(vehiculos_10s) sobre todas las lecturas crudas de esa hora ≈ total de vehículos (se usa el campo crudo, no vehiculos_min, porque las ventanas deslizantes de 60s se solapan y sobrecontarían)
   → se escribe una sola fila en HDFS /procesado/sensores/trafico/

6. Spark Batch ejecuta el JOIN por hora_local=09:00 entre ambas fuentes:
   → resultado en HDFS /procesado/cruzado/trafico_clima/:

   | hora_local | zona    | congestion_media_hora | velocidad_media_hora | precipitation | lluvia_bool |
   |------------|---------|----------------------|---------------------|---------------|-------------|
   | 09:00      | Nervión | 63.4%                | 18.3 km/h           | 0.0 mm        | false       |

7. Esa fila enriquecida alimenta el Proceso 6 (correlación lluvia–tráfico)
   y el panel de Grafana de movilidad histórica.
```

---

### 5.1.1 Enriquecimiento en Tiempo Real — Cruces Streaming con APIs y entre Sensores

El paso 3c del pipeline streaming es el que justifica el Big Data en este proyecto. Una base de datos convencional puede recibir lecturas de sensores, validarlas y lanzar alertas simples. Lo que no puede hacer es cruzar múltiples flujos de datos a la vez en el momento en que llegan, antes de guardarlos, y producir una decisión contextualizada que ninguna fuente podría tomar sola.

**Cómo funciona técnicamente el enriquecimiento:**

Las APIs se consultan con la frecuencia que corresponde a cada una mediante el proceso batch y su último valor se guarda en HDFS (Open-Meteo y OpenWeather cada hora; REE Precio cada hora; REE Balance una vez al día a las 07:00h). Al arrancar el streaming — y al actualizarse el dato en HDFS — Spark carga ese valor en memoria como un DataFrame estático distribuido a todos los nodos del cluster. Cada microbatch que llega de Kafka se cruza con ese contexto en memoria. No hay llamada externa en tiempo real: el dato de la API ya está disponible localmente.

```
API (frecuencia variable) → HDFS /procesado/apis/ultima_hora/
                         │
                         ▼ (cargado en memoria como DataFrame estático)
Kafka (sensores) → Spark Streaming
                         │
                    [Fase 1: Validación]
                         │
                    [Fase 2: Derivación — solo tráfico]
                         │
     ┌───────────────────┼────────────────────┬──────────────────────────┐
     ▼                   ▼                    ▼                          ▼
Alertas inmediatas  Anomalías           JOIN en vivo               Agregado horario
(condición puntual) sostenidas          (stream + API estática)    → HDFS /procesado/sensores/
→ Elasticsearch     (ventana temporal)  → Conocimiento             (para JOIN batch y
→ Grafana           → Elasticsearch     contextualizado            Spark histórico)
(Panel Alertas)     → Grafana           → Elasticsearch
                    (Panel Alertas)     → Grafana (dash. temáticos)
```

**Los seis cruces en tiempo real del proyecto:**

---

**Cruce 1 — Tráfico + Open-Meteo (precipitación + condición meteorológica)**

`congestion_pct` derivado del sensor (Fase 2) + `precipitation` y `weathercode` de Open-Meteo cargados en memoria, evaluados en ventana de 10 minutos.

El operador ve en el panel el nivel de congestión de cada zona. Sin contexto, no sabe si debe escalar recursos o no. Con el cruce, el sistema clasifica cada evento de congestión sostenida distinguiendo no solo si hay lluvia, sino qué tipo de condición meteorológica la provoca. La niebla (weathercode 45 y 48) puede causar congestión sin precipitación, lo que sin este campo quedaría clasificado como "congestión anómala" cuando en realidad tiene una causa climática clara. La ventana de 10 minutos evita falsas alarmas por picos puntuales:

| Condición sostenida 10 min | Clasificación en tiempo real | Etiqueta interna | Acción del operador |
|---|---|---|---|
| `congestion_pct > 50` + `precipitation > 0` + `weathercode` en [61,63,65,80,81,82] | Congestión esperada por lluvia | `congestion_lluvia` | Notificación informativa |
| `congestion_pct > 50` + `precipitation > 0` + `weathercode` = 95 | Congestión esperada por tormenta — intensidad alta | `congestion_tormenta` | Notificación informativa de mayor prioridad |
| `congestion_pct > 50` + `precipitation = 0` + `weathercode` en [45,48] | Congestión esperada por niebla — visibilidad reducida sin lluvia | `congestion_niebla` | Notificación informativa |
| `congestion_pct > 50` + `precipitation = 0` + `weathercode` en [1,2,3] | Congestión sin causa climática (cielo variable, sin precipitación ni niebla) | `congestion_anom_variable` | Alerta prioritaria, investigar |
| `congestion_pct > 50` + `precipitation = 0` + `weathercode` = 0 | Congestión anómala sin causa climática — cielo completamente despejado | `congestion_anom_despejado` | Alerta prioritaria, investigar |
| Cualquier otro `weathercode` no clasificable | Congestión sin contexto climático determinable | `congestion_sin_clasificar` | El operador inspecciona la fuente de Open-Meteo |

Sin este cruce, lluvia, tormenta, niebla y congestión anómala generan la misma alerta. Con él, el operador recibe información accionable diferenciada según la causa real.

> **Nota sobre umbrales:** el umbral de este cruce (>50%) y el de la alerta operativa de la sección 5.1 (>95%) son distintos porque tienen propósitos distintos. El 50% es el umbral de *clasificación contextual*: a partir de ahí, el sistema enriquece el evento con la información de lluvia para que el operador pueda leerlo con contexto. El 95% es el umbral de *alerta crítica*: solo a partir de ese nivel, sostenido durante 10 minutos, se genera la alerta de congestión grave en Grafana (Panel de Alertas). Un evento entre 50% y 95% se muestra en el panel contextualizado pero no activa la alerta.

**Resumen de umbrales de congestión en el sistema:**

| Umbral | Contexto | Propósito |
|---|---|---|
| `congestion_pct > 50` | Cruce 1 (Tráfico + condición meteorológica) | Clasificación contextual: el sistema enriquece con precipitación y weathercode para que el operador distinga congestión por lluvia, tormenta, niebla o causa anómala sin origen climático |
| `congestion_pct > 95` | Alerta crítica (sección 5.1) | Alerta operativa grave: congestión extrema sostenida 10 min independientemente del contexto climático o de contaminación |

---

**Cruce 2 — Ruido + Open-Meteo (temperatura)**

`leq_30s_db` del sensor + `temperature_2m` de Open-Meteo cargado en memoria.

El panel siempre muestra el nivel de ruido de cada zona. Lo que cambia según la temperatura es la clasificación y la prioridad de la alerta. En ambos casos el operador puede ver el dato y decidir si actuar:

| Condición | Clasificación | Etiqueta interna | Prioridad en panel |
|---|---|---|---|
| `leq_30s_db > 65` (23:00–07:00) + `temperature_2m > 25°C` | Ocio exterior esperado por calor | `ocio_esperado_calor` | Notificación informativa — puede ser botellón u ocio nocturno |
| `leq_30s_db > 65` (23:00–07:00) + `temperature_2m` entre 18°C y 25°C | Contexto térmico ambiguo — no es calor extremo ni noche fría | `contexto_termico_ambiguo` | Notificación informativa — el operador valora si actuar |
| `leq_30s_db > 65` (23:00–07:00) + `temperature_2m < 18°C` | Ruido anómalo sin causa climática | `ruido_anom_sin_causa_climatica` | Alerta prioritaria — el operador investiga |

En ningún caso se ignora el dato. Si hay ruido alto con calor se muestra como "esperado" pero sigue visible porque puede tratarse de una situación que requiera atención (concentración de personas, incidente, etc.). La temperatura solo informa la prioridad, no filtra la información.

---

**Cruce 3 — Eléctrico + REE (precio €/MWh)**

`consumo_kw` del sensor + `precio_mwh` de REE cargado en memoria.

El sensor mide en kilovatios (kW) y REE en euros por megavatio-hora (€/MWh). Para calcular el coste hay que convertir primero las unidades:

```
consumo_mw = consumo_kw / 1000
coste_eur_hora = consumo_mw × precio_mwh
```

El valor principal de este cruce no es saber cuánto gasta la ciudad en términos absolutos, sino detectar anomalías que solos el sensor no puede detectar. Un consumo de 800 kW puede ser normal o anómalo según el precio de la luz en ese momento y la franja horaria:

| Condición | Clasificación | Etiqueta interna | Acción |
|---|---|---|---|
| Consumo elevado para la franja + `precio_mwh` alto | Impacto económico anómalo — posible alumbrado defectuoso o consumo no autorizado | `impacto_economico_anom` | Alerta al operador |
| Consumo elevado para la franja + `precio_mwh` bajo | Consumo alto en hora barata — menor urgencia | `consumo_alto_precio_bajo` | Notificación informativa |
| Consumo normal + `precio_mwh` alto | Situación controlada | `situacion_controlada` | Sin alerta |

El precio convierte el consumo en un indicador económico que hace visible lo que en vatios pasaría desapercibido.

> **Nota:** el sensor eléctrico incluye el campo `tipo_zona` (residencial, industrial), que refleja perfiles de consumo distintos según el tipo de zona. En la implementación actual, los umbrales de clasificación de este cruce son globales y no se diferencian por `tipo_zona`. Extender el modelo para usar umbrales distintos por tipo de zona queda como mejora futura.

---

**Cruce 4 — Eléctrico + Open-Meteo (temperatura + humedad)**

`consumo_kw` del sensor + `temperature_2m` y `relativehumidity_2m` de Open-Meteo cargados en memoria.

Un consumo eléctrico alto en una zona tiene causas distintas según la temperatura y la humedad exterior. La humedad refina la clasificación porque una temperatura de 35°C con humedad alta (sensación térmica elevada) dispara el uso de aire acondicionado con mucha más intensidad que un día seco a la misma temperatura. El cruce solo actúa cuando `consumo_kw > 600`; ese umbral es el de "consumo elevado para la franja" que la sección 5.1 deja sin concretar:

| Condición | Clasificación | Etiqueta interna | Acción |
|---|---|---|---|
| `consumo_kw > 600` + `temperature_2m > 35°C` + `relativehumidity_2m > 60%` | Consumo esperado por calor húmedo — máxima presión sobre el sistema de climatización | `consumo_esperado_calor_humedo` | Notificación informativa |
| `consumo_kw > 600` + `temperature_2m > 35°C` + `relativehumidity_2m <= 60%` | Consumo esperado por calor seco — impacto moderado | `consumo_esperado_calor_seco` | Notificación informativa |
| `consumo_kw > 600` + `temperature_2m <= 35°C` | Consumo anómalo sin causa climática | `consumo_anom_sin_causa_climatica` | Alerta al operador — posible fallo en la red |

> **Nota sobre los dos umbrales eléctricos del sistema:** la alerta operativa de la sección 5.1 dispara con `consumo_kw > 800` (consumo claramente anormal, alerta inmediata sin contexto). El Cruce 4 dispara antes, con `consumo_kw > 600`, para empezar a clasificar el consumo elevado pero todavía dentro del rango operativo en función de la temperatura y la humedad. Es la misma lógica que en el Cruce 1: un umbral más bajo para *contextualizar* y otro más alto para *alertar*.

> **Nota:** al igual que en el Cruce 3, los umbrales son globales y no se diferencian por `tipo_zona`. El campo está disponible en el dato del sensor y podría usarse para ajustar los umbrales por tipo de zona en una extensión futura del modelo.

---

**Cruce 5 — Contaminación + OpenWeather Air Quality + Open-Meteo (dirección del viento)**

`pm2_5` y `no2` del sensor por zona + `pm2_5` y `no2` de OpenWeather para Sevilla + `winddirection_10m` de Open-Meteo, todos cargados en memoria.

OpenWeather mide la calidad del aire para Sevilla en general. Los sensores del proyecto miden por zonas concretas. Cuando hay una discrepancia grande entre ambos, puede significar dos cosas distintas: que el sensor está fallando, o que hay un evento local real de contaminación en esa zona específica. La dirección del viento añade un tercer vector de interpretación: si el sensor de una zona registra valores muy superiores a OpenWeather y el viento sopla desde una zona industrial o con tráfico denso hacia esa zona, la contaminación local tiene una causa explicable. El sistema combina los tres datos para ofrecer al operador la interpretación más informada posible:

| Condición | Interpretación en tiempo real | Etiqueta interna | Acción |
|---|---|---|---|
| Diferencia absoluta sensor/OpenWeather ≤ 15 µg/m³ en PM2.5 y NO₂ | Lecturas coherentes — problema de contaminación real en la ciudad | `lecturas_coherentes` | El panel activa protocolo de alerta si supera umbral |
| Diferencia absoluta > 15 µg/m³ en PM2.5 + viento desde zona contaminante | Discrepancia probable por evento local real: el viento puede estar arrastrando contaminación hacia esa zona específica | `discrepancia_posible_evento_local_viento` | Panel muestra la discrepancia y la dirección del viento — operador puede confirmar sin esperar |
| Diferencia absoluta > 15 µg/m³ en PM2.5 + viento desde zona limpia o viento muy bajo | Discrepancia sin explicación climática: posible sensor defectuoso | `discrepancia_posible_sensor_defectuoso` | Panel muestra la discrepancia — operador investiga antes de activar protocolo ciudadano |

> **Nota sobre el criterio absoluto frente al porcentual:** el sistema usa diferencia absoluta (`|sensor − OpenWeather| > 15 µg/m³`) y no diferencia porcentual. El motivo es la estabilidad numérica: cuando OpenWeather devuelve valores bajos (cercanos a 0 µg/m³, frecuentes en días limpios), una diferencia porcentual produce ratios enormes incluso ante variaciones físicamente irrelevantes. El criterio absoluto refleja mejor el concepto operativo —*cuánta diferencia hay realmente entre las dos lecturas en la unidad del fenómeno*— y se alinea con los umbrales legales OMS, que también se expresan en µg/m³.

> **Nota sobre las "zonas contaminantes" en la dirección del viento:** el sistema considera "viento desde zona contaminante" cuando `winddirection_10m` está en el rango 180°–360° (sur, suroeste, oeste, noroeste y norte). Esta concretización refleja la disposición urbana de Sevilla: el Polígono Norte (industrial), el Polígono Sur (residencial con tráfico denso) y las grandes arterias de circulación de la ciudad se encuentran predominantemente al sur, suroeste y oeste del centro, por lo que viento procedente de esos cuadrantes puede arrastrar contaminantes hacia las zonas residenciales centrales y orientales. Vientos del este o noreste (0°–180°) provienen de áreas con menor densidad emisora y se consideran "limpios" a efectos de esta clasificación.

En ningún caso se descarta la lectura del sensor con discrepancia. Se muestra siempre, pero marcada como "pendiente de verificación", para que el operador decida si actuar o esperar confirmación.

---

**Cruce 6 — Agua + Open-Meteo (temperatura)**

`presion_bar` y `caudal_lts_s` del sensor + `temperature_2m` de Open-Meteo cargado en memoria.

Una caída de presión en la red de agua puede tener dos causas muy distintas. El caudal actúa como señal corroboradora: en un consumo legítimo por calor, la presión cae porque el agua se está usando (caudal moderado-alto pero dentro de rango); en una rotura, la presión cae porque el agua sale fuera de la red (caudal también alto, pero la presión no se recupera):

| Condición | Clasificación | Etiqueta interna | Acción |
|---|---|---|---|
| `presion_bar < 1.5` + `temperature_2m > 35°C` + `caudal_lts_s` en rango normal | Caída esperada por alto consumo en día de calor | `caida_esperada_calor` | Monitorizar, no escalar |
| `presion_bar < 1.5` + `caudal_lts_s > 200` + `temperature_2m` normal | Rotura o fuga confirmada por dos métricas sin causa climática | `rotura_confirmada_sin_calor` | Alerta crítica inmediata a mantenimiento |
| `presion_bar < 1.5` + `caudal_lts_s > 200` + `temperature_2m > 35°C` | Fuga probable incluso con calor — el caudal descarta consumo normal | `fuga_probable_incluso_con_calor` | Alerta crítica a mantenimiento, prioridad alta |
| `presion_bar < 1.5` + `caudal_lts_s` en rango normal + `temperature_2m` normal | Presión baja sin patrón claro — ni calor justifica una caída esperada ni el caudal confirma fuga | `presion_baja_causa_indeterminada` | El operador inspecciona el tramo manualmente |

Sin la temperatura, el operador no puede distinguir si una bajada de presión requiere intervención inmediata o es un efecto esperado del calor. Sin el caudal (en su unidad correcta de l/s), no puede confirmar si la presión baja está drenando agua fuera de la red o simplemente siendo consumida.

---

### 5.2 ETL en Spark Batch (APIs — Histórico)

Cada API tiene su propio ETL porque cada una devuelve una estructura JSON diferente.

#### ETL de REE — Triple explode()

El JSON de REE tiene tres niveles de anidamiento antes de llegar a los datos:

```
included[]                  → explode() → tipo_grupo (Renovable, No-Renovable...)
  .attributes.content[]    → explode() → tipo_fuente (Eólica, Nuclear, Solar...)
    .attributes.values[]   → explode() → valor_mwh, porcentaje, datetime
```

**Limpieza posterior:**

| Problema | Transformación |
|---|---|
| `valor_mwh` nulo | `dropna(subset=["valor_mwh", "fecha"])` |
| Valores negativos | `filter(col("valor_mwh") >= 0)` |
| Fechas mal formateadas | `to_timestamp` con patrón explícito |
| Duplicados por reintentos de API | `dropDuplicates(["fecha", "tipo_fuente"])` |
| Porcentajes > 1 (error de escala) | `filter(col("porcentaje") <= 1.0)` |

---

#### ETL de Open-Meteo — Formato columnar, reconstrucción de filas

Open-Meteo devuelve los datos en formato **columnar** (arrays paralelos), no como lista de registros. El ETL debe reconstruir la tabla fila a fila usando `posexplode`:

**Limpieza posterior:**

| Problema | Transformación |
|---|---|
| Precipitación nula (sin lluvia) | `fillna(0, subset=["precipitation"])` |
| Temperatura fuera de rango físico | `filter(col("temperature_2m").between(-10, 55))` |
| Viento negativo | `filter(col("windspeed_10m") >= 0)` |
| Dirección de viento fuera de rango físico | `filter(col("winddirection_10m").between(0, 360))` |
| Humedad fuera de rango físico | `filter(col("relativehumidity_2m").between(0, 100))` |
| Weathercode no reconocido | `filter(col("weathercode").isin([0,1,2,3,45,48,51,53,55,61,63,65,71,73,75,77,80,81,82,85,86,95,96,99]))` |
| Duplicados por reintento de API | `dropDuplicates(["fecha"])` |

---

#### ETL de OpenWeather Air Quality — Histórico horario

La ingesta de OpenWeather en el proyecto usa el endpoint histórico (`/air_pollution/history`) para mantener la naturaleza batch y trabajar con una ventana temporal de 24h por ejecución.

**Limpieza posterior:**

| Problema | Transformación |
|---|---|
| Valores negativos en componentes | `filter(col("pm2_5") >= 0)`, idem para el resto |
| `dt` fuera del rango horario esperado | `filter(col("fecha").between(hora_inicio, hora_fin))` |
| Duplicados por reintento de ingesta | `dropDuplicates(["fecha"])` |
| AQI fuera de rango (1–5) | `filter(col("aqi").between(1, 5))` |

---

### 5.3 JOINs entre Fuentes — Convenciones Compartidas

Una vez todas las fuentes están limpias en HDFS, los procesos batch las unen para generar el conocimiento del proyecto. Los JOINs no son una etapa Spark Batch independiente: los ejecutan los Procesos 6 y 7 como primer paso interno (ver sección 5.4) y dejan el resultado en `/procesado/cruzado/` para trazabilidad. Esta sección recoge las convenciones que comparten todos los JOINs del sistema (clave temporal, semántica del cruce y campos derivados) para no repetirlas en cada proceso.

**Normalización de timestamps — columna `hora_local`**

Cada fuente entrega el tiempo en un formato distinto. Antes de cualquier JOIN, el ETL de cada fuente genera una columna estandarizada `hora_local` (timestamp en `Europe/Madrid`, truncado a la hora). Todos los JOINs se hacen exclusivamente sobre esta columna:

| Fuente | Formato original | Transformación |
|---|---|---|
| Sensores IoT | `"2026-04-14T08:00:10+00:00"` (ISO con zona UTC) | `to_timestamp` con `XXX` → `from_utc_timestamp("Europe/Madrid")` → `date_trunc("hour", ...)` |
| Open-Meteo | `"2026-04-14T00:00"` (ISO sin zona, ya local) | `date_trunc("hour", to_timestamp(...))` directo |
| OpenWeather | `1776124800` (Unix UTC en segundos) | `from_unixtime` → `from_utc_timestamp(..., "Europe/Madrid")` → `date_trunc("hour", ...)` |
| REE | `"2026-01-01T00:00:00.000+01:00"` (ISO con zona) | `to_timestamp` con patrón explícito → `date_trunc("hour", ...)` |

**Dos tipos de JOIN: enriquecimiento y comparación**

Es importante entender que no todos los JOINs tienen el mismo propósito:

**JOINs de enriquecimiento** (la mayoría): el sensor aporta *qué pasó en la ciudad* y la API aporta *el contexto de ese momento*. No se comparan valores entre sí, simplemente se unen en la misma fila para poder analizarlos juntos. Por ejemplo, el sensor de tráfico sabe que hubo 63.4% de congestión a las 09:00 en Nervión, y Open-Meteo sabe que a las 09:00 no llovía. El JOIN une esos dos hechos. El resultado permite responder: ¿había lluvia cuando ocurrió ese atasco? No. Eso es enriquecimiento.

**JOIN de comparación** (solo contaminación): el sensor de contaminación y OpenWeather Air Quality miden exactamente lo mismo — PM2.5 y NO₂ — en las mismas unidades (µg/m³). Aquí el JOIN sí compara los valores entre sí para validar la calidad del sensor sintético. Si el sensor da 22.4 µg/m³ de PM2.5 y OpenWeather da 19.1 µg/m³, la diferencia absoluta es de 3.3 µg/m³, dentro del margen aceptable (≤ 15 µg/m³). Si la diferencia absoluta supera los 15 µg/m³ en PM2.5 o NO₂, el sistema marca ese sensor como posiblemente defectuoso. La comparación se limita a PM2.5 y NO₂ porque son los únicos campos que el ETL agrega en la ventana horaria (`pm2_5_medio`, `no2_medio`) y que por tanto están disponibles a la misma granularidad que OpenWeather en el momento del JOIN. Este es el único JOIN donde sensor y API miden lo mismo y se confrontan directamente.

**Campo derivado en el JOIN de tráfico — `lluvia_bool`**

Tras el JOIN entre el agregado horario del sensor de tráfico y Open-Meteo, se añade una columna booleana derivada:

```python
.withColumn("lluvia_bool", col("precipitation") > 0)
```

`lluvia_bool` es el campo que consume el Proceso 6 (correlación lluvia–tráfico) para separar horas con lluvia de horas sin lluvia. Aunque `precipitation` ya está disponible en la fila unida, la columna derivada simplifica la lógica de agrupación y garantiza consistencia con la clasificación binaria usada en el streaming (Cruce 1). El campo no se deriva antes del JOIN porque requiere el valor de `precipitation` que aporta Open-Meteo.

**Filtro nocturno en el cruzado de ruido — `/procesado/cruzado/ruido_clima/`**

El JOIN entre el agregado horario del sensor de ruido y la temperatura de Open-Meteo lo ejecuta el Proceso 7 como primer paso e incluye un filtro de horas nocturnas antes de escribir el resultado:

```python
.filter((hour(col("hora_local")) >= 23) | (hour(col("hora_local")) < 7))
```

Solo las filas cuya `hora_local` cae en la franja 23:00–07:00 se escriben en `/procesado/cruzado/ruido_clima/`. La agregación mensual del propio Proceso 7 ya opera sobre el cruce filtrado, y todos los registros que contiene `/procesado/cruzado/ruido_clima/` son ya nocturnos por construcción.

---

### 5.4 Spark — Agregaciones Históricas

> **Prerequisito:** esta sección asume que las secciones 5.1 y 5.2 ya han ejecutado sus ETLs y han poblado `/procesado/sensores/`, `/procesado/apis/` y `/errores/`. Cada proceso lee de su propia carpeta de entrada: `/procesado/sensores/` (Procesos 1, 2 y 5), `/procesado/apis/ree/balance/` (Proceso 3), `/errores/` (Proceso 4), y combinación de sensor + Open-Meteo (Procesos 6 y 7, que hacen su propio JOIN internamente). Consulta la tabla al final de esta sección para ver la entrada exacta de cada proceso.

Procesos Spark desarrollados en Python, ejecutados periódicamente sobre todo el histórico acumulado en HDFS. Sustituyen el rol que tendría MapReduce, aprovechando la misma infraestructura Spark ya presente en el stack.

**Tres tipos de entrada según el proceso:**

**Procesos que leen solo el agregado de sensores (1, 2, 5):** leen de `/procesado/sensores/`, que contiene el agregado horario de los sensores antes del JOIN. Sus preguntas no necesitan el contexto de ninguna API — el sensor solo ya tiene toda la información necesaria:
- Proceso 1: "¿Cuánto ha consumido cada barrio este mes?" → el sensor eléctrico solo ya lo sabe.
- Proceso 2: "¿Qué zonas están más congestionadas por franja horaria?" → el sensor de tráfico solo ya lo sabe, con `congestion_media_hora` derivada en el ETL streaming.
- Proceso 5: "¿Qué promedio de PM2.5 y NO₂ tiene cada zona al mes?" → el sensor de contaminación solo ya lo sabe.

**Proceso que lee solo una API (Proceso 3):** es el único proceso que no usa datos de sensores. Su entrada es exclusivamente el balance eléctrico de REE (`/procesado/apis/ree/balance/`). Su pregunta es nacional, no urbana: "¿qué porcentaje del mix eléctrico fue renovable cada día?" Los sensores de Sevilla no aportan nada a esa pregunta. La conexión con los datos de consumo de la ciudad ocurre después visualmente en Grafana, no como JOIN técnico en el pipeline.

**Proceso 4:** lee de `/errores/`, donde Spark Streaming deposita exclusivamente los mensajes clasificados como errores técnicos de sensor (sección 5.1). Los valores físicamente imposibles se descartan en tiempo real sin llegar a HDFS, y las alertas operativas no pasan por `/errores/`. Todo lo que el Proceso 4 encuentra ahí corresponde a dispositivos potencialmente defectuosos, haciendo que el conteo por sensor sea un indicador fiable para planificar mantenimiento.

**Procesos que hacen su propio JOIN (6 y 7):** son los únicos procesos cuyas preguntas requieren las dos fuentes a la vez:
- Proceso 6: "¿La lluvia aumenta la congestión?" → necesita `congestion_media_hora` del sensor Y la lluvia de Open-Meteo en la misma fila.
- Proceso 7: "¿El calor nocturno aumenta el ruido?" → necesita `leq_1h_db` del sensor Y la temperatura de Open-Meteo en la misma fila. El filtro de horas nocturnas (23:00–07:00) se aplica como primer paso sobre el agregado de ruido antes del JOIN.

Estos dos procesos leen directamente `/procesado/sensores/{trafico,ruido}/` y `/procesado/apis/openmeteo/`, ejecutan el JOIN como primer paso del proceso, y **dejan el resultado del cruce en HDFS** (`/procesado/cruzado/trafico_clima/` y `/procesado/cruzado/ruido_clima/`) para trazabilidad, antes de seguir con la agregación mensual y el cálculo de la correlación. Esto significa que la carpeta `/procesado/cruzado/` se rellena como efecto colateral de los Procesos 6 y 7, no como una etapa Spark Batch independiente.

**Generación de datos históricos para demostración:**

En un sistema en producción, las carpetas `/procesado/sensores/`, `/procesado/apis/` y `/errores/` se irían llenando solo a medida que el pipeline corre hora a hora. Para el proyecto, esos datos históricos se generan mediante un script Python (`generar_datos_historicos.py`) que simula 3 meses de datos sintéticos con los esquemas exactos que produciría el pipeline real, y los escribe en las carpetas correspondientes de HDFS. Los siete procesos batch leen después de ese contenido sin necesidad de que el streaming haya corrido durante meses.

| Proceso | Entrada | Salida | Periodicidad |
|---|---|---|---|
| **1** | `/procesado/sensores/electrico/` | Consumo eléctrico total (kWh) por zona y mes | Mensual |
| **2** | `/procesado/sensores/trafico/` | Ranking de zonas más congestionadas por franja horaria | Semanal |
| **3** | `/procesado/apis/ree/balance/` | Cuántos días al mes operó la red con más del 70% renovable | Mensual |
| **4** | `/errores/` | Conteo de anomalías por sensor y día (mantenimiento) | Diaria |
| **5** | `/procesado/sensores/contaminacion/` | Promedio mensual de PM2.5 y NO₂ por zona | Mensual |
| **6** | `/procesado/sensores/trafico/` + `/procesado/apis/openmeteo/` | Correlación lluvia–tráfico por zona y mes (y deja `/procesado/cruzado/trafico_clima/` para trazabilidad) | Mensual |
| **7** | `/procesado/sensores/ruido/` + `/procesado/apis/openmeteo/` | Correlación temperatura nocturna–ruido por zona y mes (y deja `/procesado/cruzado/ruido_clima/` para trazabilidad) | Mensual |